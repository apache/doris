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

suite("test_spatial_wkb_compatibility") {
    // Separate meridians can become a proper S2 crossing with four distinct rounded endpoints.
    String meridian = "01020000000200000000000000000000400000000000004d4000000000000000400000000000804d40"
    String neighboringMeridian = "010200000002000000010000000000004048e17a14ae274d400100000000000040e17a14ae47014d40"
    for (boolean reverse : [false, true]) {
        String left = reverse ? neighboringMeridian : meridian
        String right = reverse ? meridian : neighboringMeridian
        for (String function : ["ST_Intersects", "ST_Disjoint", "ST_Distance", "ST_DWithin"]) {
            String radius = function == "ST_DWithin" ? ", 0" : ""
            test {
                sql """select ${function}(ST_GeogFromWKB('${left}'),
                    ST_GeogFromWKB('${right}')${radius})"""
                exception "ambiguous spherical"
            }
        }
    }
    qt_tiny_raw_geography_crossing """select ST_Intersects(a,b), ST_Disjoint(a,b),
        ST_Distance(a,b), ST_DWithin(a,b,0), ST_Intersects(b,a), ST_Distance(b,a)
        from (select ST_GeogFromWKB('0102000000020000001656e79eaf03d2bc00000000000000001656e79eaf03d23c0000000000000000') a,
            ST_GeogFromWKB('01020000000200000000000000000000001656e79eaf03d2bc00000000000000001656e79eaf03d23c') b) shapes"""

    // A scanned point far south must not perform an exact proof for every edge of a constant line.
    int vertexCount = 10000
    def lineBytes = java.nio.ByteBuffer.allocate(9 + 16 * vertexCount)
            .order(java.nio.ByteOrder.LITTLE_ENDIAN)
    lineBytes.put((byte) 1).putInt(2).putInt(vertexCount)
    for (int i = 0; i < vertexCount; i++) {
        lineBytes.putDouble(i % 2 == 0 ? -1.0d : 1.0d).putDouble((double) i / (vertexCount - 1))
    }
    String zigzag = lineBytes.array().encodeHex().toString()
    qt_constant_geography_line_scanned_points """select count(l), count(p),
        sum(ST_Intersects(l,p)), sum(ST_Intersects(p,l)),
        sum(ST_Disjoint(l,p)), sum(ST_Disjoint(p,l)),
        sum(ST_Contains(l,p)), sum(ST_Within(p,l)), sum(ST_Touches(l,p))
        from (select ST_GeogFromWKB('${zigzag}') l,
            ST_GeogFromWKB(ST_AsBinary(ST_Point(0, -20.0 + number / 10000.0))) p
            from numbers("number" = "10000")) shapes"""

    // Legacy STRING functions keep their historical XY interpretation of EWKB dimension flags.
    // Typed functions reject PostGIS EWKB flags/SRID; ISO Z/M is retained separately.
    ["0101000080", "0101000040", "01010000C0", "01010000A0E6100000",
     "0101000060E6100000", "01010000E0E6100000"].eachWithIndex { header, index ->
        def ewkb = header + "000000000000F03F0000000000000040" + "00000000000008400000000000001040"
        "qt_ewkb_${index}"("""select ST_AsText(ST_GeometryFromWKB('${ewkb}')),
            ST_AsText(ST_GeomFromWKB('${ewkb}')),
            ST_GeometryFromWKBTyped('${ewkb}') is null,
            ST_GeogFromWKB('${ewkb}') is null""")
    }
    // ISO WKB dimensional type codes were never part of the legacy XY contract.
    qt_iso_dimensions """select ST_GeometryFromWKB(
        '01E9030000000000000000F03F00000000000000400000000000000840') is null,
        ST_GeometryFromWKBTyped(
        '01E9030000000000000000F03F00000000000000400000000000000840') is null"""
    qt_spherical_dateline """select ST_Intersects(ST_GeogFromWKB('0102000000020000000000000000406540000000000000000000000000004065c00000000000000000'), ST_GeogFromWKB('010100000000000000008066400000000000000000')),
        ST_Disjoint(ST_GeogFromWKB('0102000000020000000000000000406540000000000000000000000000004065c00000000000000000'), ST_GeogFromWKB('010100000000000000008066400000000000000000')), ST_Distance(ST_GeogFromWKB('0102000000020000000000000000406540000000000000000000000000004065c00000000000000000'), ST_GeogFromWKB('010100000000000000008066400000000000000000')),
        ST_Intersects(ST_GeogFromWKB('01030000000100000005000000000000000040654000000000000024c000000000004065c000000000000024c000000000004065c0000000000000244000000000004065400000000000002440000000000040654000000000000024c0'), ST_GeogFromWKB('010100000000000000000000000000000000000000')), ST_Intersects(ST_GeogFromWKB('01030000000100000005000000000000000040654000000000000024c000000000004065c000000000000024c000000000004065c0000000000000244000000000004065400000000000002440000000000040654000000000000024c0'), ST_GeogFromWKB('010100000000000000008066400000000000000000'))"""
    qt_open_geography_line """select ST_Intersects(ST_GeogFromWKB('01030000000100000005000000000000000000e0bf000000000000e0bf000000000000e03f000000000000e0bf000000000000e03f000000000000e03f000000000000e0bf000000000000e03f000000000000e0bf000000000000e0bf'), ST_GeogFromWKB('01020000000400000000000000000000c0000000000000000000000000000000c000000000000000400000000000000040000000000000004000000000000000400000000000000000')),
        ST_Intersects(ST_GeogFromWKB('01020000000400000000000000000000c0000000000000000000000000000000c000000000000000400000000000000040000000000000004000000000000000400000000000000000'), ST_GeogFromWKB('01030000000100000005000000000000000000e0bf000000000000e0bf000000000000e03f000000000000e0bf000000000000e03f000000000000e03f000000000000e0bf000000000000e03f000000000000e0bf000000000000e0bf'))"""
    qt_geography_position_aliases """select ST_Intersects(ST_GeogFromWKB('010100000000000000008066400000000000000000'), ST_GeogFromWKB('010100000000000000008066c00000000000000000')),
        ST_Disjoint(ST_GeogFromWKB('010100000000000000008066400000000000000000'), ST_GeogFromWKB('010100000000000000008066c00000000000000000')),
        ST_Intersects(ST_GeogFromWKB('010100000000000000000000000000000000805640'), ST_GeogFromWKB('010100000000000000008056400000000000805640')),
        ST_Within(ST_GeogFromWKB('0101000000000000000000f03f0000000000000040'), ST_GeogFromWKB('0101000000000000000000f03f0000000000000040')), ST_Contains(ST_GeogFromWKB('0101000000000000000000f03f0000000000000040'), ST_GeogFromWKB('0101000000000000000000f03f0000000000000040'))"""
    qt_geography_cardinal_bearings """select round(ST_Azimuth(ST_GeogFromWKB('010100000000000000000024400000000000804640'), ST_GeogFromWKB('010100000000000000000024400000000000004740')), 12),
        round(ST_Azimuth(ST_GeogFromWKB('010100000000000000000024400000000000804640'), ST_GeogFromWKB('010100000000000000000024400000000000004640')), 12),
        round(ST_Azimuth(ST_GeogFromWKB('010100000000000000000000000000000000000000'), ST_GeogFromWKB('0101000000000000000000f03f0000000000000000')), 12),
        round(ST_Angle(ST_GeogFromWKB('010100000000000000000024400000000000004740'), ST_GeogFromWKB('010100000000000000000024400000000000804640'), ST_GeogFromWKB('010100000000000000000024400000000000004640')), 12)"""
    // At latitude 45 and a 90-degree longitude difference, the bearing is atan2(sqrt(2), 1).
    // A north reference gives the same clockwise angle; the west endpoint checks normalization.
    order_qt_geography_diagonal_bearings """select id,
        round(ST_Azimuth(a, b), 12), round(ST_Angle(n, a, b), 12)
        from (select number as id,
            ST_GeogFromWKB('010100000000000000000000000000000000804640') a,
            ST_GeogFromWKB(case number when 0
                then '010100000000000000008056400000000000804640'
                else '010100000000000000008056c00000000000804640' end) b,
            ST_GeogFromWKB('010100000000000000000000000000000000004740') n
            from numbers("number" = "2")) shapes"""

    // At V=(0,45), A=(90,delta), B=(90,0), the clockwise angle is
    // atan(tan(delta*pi/180)/sqrt(2)). Retain tiny positive angles through SQL binding and execution.
    def tangentCancellationInputs = [
        ['1e-17', '0101000000000000000080564097d44646f50e673c'],
        ['1e-16', '01010000000000000000805640bc89d897b2d29c3c'],
        ['1e-14', '010100000000000000008056409b2ba1869b84063d'],
        ['1e-9', '0101000000000000000080564095d626e80b2e113e']
    ]
    def tangentCancellationRows = tangentCancellationInputs.withIndex().collect { input, id ->
        "select ${id} id, cast(${input[0]} as double) delta, " +
                "ST_GeogFromWKB('${input[1]}') a"
    }.join(" union all ")
    order_qt_geography_tangent_cancellation """select id, forward_angle > 0,
        abs(forward_angle / expected_angle - 1) < 1e-12,
        reverse_angle < 2*pi(), abs(reverse_angle - (2*pi()-expected_angle)) < 2e-14
        from (select id, ST_Angle(a,v,b) forward_angle, ST_Angle(b,v,a) reverse_angle,
            atan(tan(delta*pi()/180)/sqrt(2.0)) expected_angle
            from (select id, delta, a,
                ST_GeogFromWKB('010100000000000000000000000000000000804640') v,
                ST_GeogFromWKB('010100000000000000008056400000000000000000') b
                from (${tangentCancellationRows}) input_rows) shapes) angles order by id"""

    // Recognized default CRS case aliases retain the same calculation and write identity.
    qt_default_geography_crs_case """select
        ST_Distance(cast(ST_GeogFromWKB('0101000000000000000000F03F0000000000000040')
            as GEOGRAPHY('ogc:crs84', 'spherical')),
            cast(ST_GeogFromWKB('0101000000000000000000F03F0000000000000040')
            as GEOGRAPHY('OgC:CrS84', 'spherical'))),
        ST_AsText(cast(ST_GeogFromWKB('0101000000000000000000F03F0000000000000040')
            as GEOGRAPHY('ogc:crs84', 'spherical')))"""

    qt_array_sorted_merge_ordinary_control """select
        array_sorted_merge((a,b)->a, array(1,3), array(2,4), true),
        array_sorted_merge((a,b)->a, array(3,1), array(4,2), false)"""

    // Native spatial keys have no SQL equality/order contract; raw bytes remain accessible.
    [geometry: "ST_GeometryFromWKBTyped", geography: "ST_GeogFromWKB"].each { kind, constructor ->
        def point1 = "0101000000000000000000F03F0000000000000040"
        "qt_raw_wkb_${kind}"("""select id, g, hex(ST_AsBinary(g))
            from (select number id, ${constructor}(to_binary(case number
                when 0 then '${point1}' when 1 then '00000000013FF00000000000004000000000000000'
                when 2 then '00' else null end)) g from numbers("number" = "4")) t order by id""")
        def point2 = "010100000000000000000008400000000000001040"
        for (def source : ["'${point1}'", "to_binary('${point1}')"]) {
            test {
                sql "select cast(${source} as ${kind})"
                exception "cannot cast"
            }
        }
        def point3 = "010100000000000000000014400000000000001840"
        def nullableShapes = """select number as id, ${constructor}(case number % 3
            when 0 then null when 1 then '${point1}' else '${point2}' end) as shape
            from numbers("number" = "6")"""
        def encodedShapes = """select number as id, ${constructor}(case number % 3
            when 0 then null when 1 then '${point1}'
            else '00000000013FF00000000000004000000000000000' end) as shape
            from numbers("number" = "6")"""
        // A scan produces both WKB byte orders for the same point.
        def pointLiteral = "${constructor}('${point1}')"
        test {
            sql """with shapes as (${encodedShapes})
                select ST_AsText(NULLIF(l.shape, r.shape))
                from shapes l join shapes r on l.id + 1 = r.id"""
            exception "nullif does not support spatial comparison"
        }
        for (String query : [
                "select shape = ${pointLiteral} from shapes",
                "select id from shapes where shape < ${pointLiteral}",
                "select array(shape) <=> array(${pointLiteral}) from shapes"]) {
            test {
                sql "with shapes as (${encodedShapes}) ${query}"
                exception "comparison predicate does not support spatial arguments"
            }
        }
        for (String function : ["array_sort", "array_reverse_sort", "array_compact"]) {
            test {
                sql "with shapes as (${encodedShapes}) select ${function}(array(shape, ${pointLiteral})) from shapes"
                exception "${function} does not support"
            }
        }
        // Input rows include both WKB byte orders; no SQL ordering exists for spatial leaves.
        for (String element : ["shape", "array(shape)", "named_struct('shape',shape)", "map('shape',shape)"]) {
            for (boolean ascending : [false, true]) {
                test {
                    sql """with shapes as (${encodedShapes}) select array_sorted_merge((a,b)->a,
                        array(${element}), array(${element}), ${ascending}) from shapes"""
                    exception "array_sorted_merge does not support"
                }
            }
        }
        test {
            sql """with shapes as (${encodedShapes}) select array_sorted_merge(
                (a,b)->cast(null as ${kind}), array(shape), array(${constructor}('${point2}')), true) from shapes"""
            exception "array_sorted_merge does not support"
        }
        test {
            sql """with shapes as (${encodedShapes})
                select array_sortby(array(id, id + 1), array(shape, ${pointLiteral})) from shapes"""
            exception "array_sortby does not support"
        }
        for (String operation : ["union", "union distinct", "intersect", "except"]) {
            test {
                sql """with shapes as (${encodedShapes})
                    select shape from shapes where id = 1 ${operation}
                    select shape from shapes where id = 2"""
                exception "GROUP BY and DISTINCT do not support spatial keys"
            }
        }
        for (String aggregate : ["array_agg", "collect_list"]) {
            test {
                sql """with shapes as (${encodedShapes})
                    select ${aggregate}(distinct shape) from shapes"""
                exception "${aggregate} DISTINCT does not support spatial arguments"
            }
        }
        test {
            sql """with shapes as (${encodedShapes}) select collect_list(distinct shape, 2) from shapes"""
            exception "collect_list DISTINCT does not support spatial arguments"
        }
        "order_qt_spatial_union_all_${kind}"("""with shapes as (${encodedShapes})
            select ST_AsText(shape), hex(ST_AsBinary(shape)) from (
                select shape from shapes where id = 1 union all
                select shape from shapes where id = 2) s""")
        "qt_spatial_plain_lists_${kind}"("""with shapes as (${encodedShapes})
            select size(array_agg(shape)), size(collect_list(shape)), size(collect_list(shape, 2))
            from shapes""")
        for (String query : [
                "select shape, count(*) from shapes group by shape",
                "select id, shape, count(*) from shapes group by id, shape",
                "select shape, count(*) from shapes group by grouping sets ((shape), ())",
                "select distinct shape from shapes",
                "select distinct id, shape from shapes",
                "select array(shape), count(*) from shapes group by array(shape)"]) {
            test {
                sql "with shapes as (${encodedShapes}) ${query}"
                exception "GROUP BY and DISTINCT do not support spatial keys"
            }
        }
        for (String expression : ["min(shape)", "max(shape)", "min(shape) over ()", "max(shape) over ()",
                "count(distinct shape)", "count(distinct id, shape)", "count(distinct shape) over ()"]) {
            test {
                sql "with shapes as (${encodedShapes}) select ${expression} from shapes"
                exception "does not support spatial arguments"
            }
        }
        // A no-FROM single row has no DISTINCT plan; use a real multi-row input.
        for (String query : ["select distinct ${constructor}(NULL) from numbers('number'='3')",
                "select count(*) from numbers('number'='3') group by ${constructor}(NULL)",
                "select min(${constructor}(NULL))", "select max(${constructor}(NULL))",
                "select count(distinct ${constructor}(NULL))"]) {
            test {
                sql query
                exception "support spatial"
            }
        }
        "order_qt_explicit_wkb_group_${kind}"("""with shapes as (${encodedShapes})
            select hex(ST_AsBinary(shape)), count(*) from shapes group by hex(ST_AsBinary(shape))""")
        "order_qt_explicit_wkb_distinct_${kind}"("""with shapes as (${encodedShapes})
            select distinct hex(ST_AsBinary(shape)) from shapes""")
        "order_qt_ordinary_key_spatial_value_${kind}"("""with shapes as (${nullableShapes})
            select id % 3, ST_AsText(any_value(shape)), count(shape) from shapes group by id % 3""")
        for (String operator : ["=", "<=>"]) {
            test {
                sql """with shapes as (${nullableShapes})
                    select count(*) from shapes l join shapes r on l.shape ${operator} r.shape"""
                exception "comparison predicate does not support spatial arguments"
            }
        }
        for (String query : [
                "select id from shapes order by shape",
                "select shape from shapes order by 1 limit 2",
                "select row_number() over (order by shape) from shapes",
                "select group_concat(cast(id as string) order by shape) from shapes"]) {
            test {
                sql "with shapes as (${nullableShapes}) ${query}"
                exception "ORDER BY does not support spatial keys"
            }
        }
        for (String input : ["cast(number as string)", "cast(cast(number as string) as json)"]) {
            test {
                sql """select cast(${input} as array<${kind}>) from numbers("number" = "3")"""
                exception "can not cast from origin type"
            }
        }
        check_sqls_result_equal(
                """with shapes as (${nullableShapes})
                    select l.id, hex(ST_AsBinary(l.shape)), hex(ST_AsBinary(r.shape))
                    from shapes l join shapes r on l.id = r.id order by l.id desc limit 4""",
                """with shapes as (${nullableShapes})
                    select id, hex(ST_AsBinary(shape)), hex(ST_AsBinary(shape))
                    from shapes order by id desc limit 4""")

        // ANY_VALUE keeps an owning spatial state without defining spatial ordering.
        "qt_single_value_aggregates_${kind}"("""with shapes as (${nullableShapes})
            select ST_AsText(any_value(shape)) in ('POINT (1 2)', 'POINT (3 4)') from shapes""")
        "qt_single_value_nulls_${kind}"("""select
            any_value(${constructor}(null)) is null from numbers("number" = "3")""")
        ["ndv", "approx_count_distinct", "histogram", "collect_set"].each { aggregate ->
            test {
                sql """with shapes as (${nullableShapes}) select ${aggregate}(shape) from shapes"""
                exception "does not support spatial arguments"
            }
        }
        ["histogram", "collect_set"].each { aggregate ->
            test {
                sql """with shapes as (${nullableShapes}) select ${aggregate}(shape, 2) from shapes"""
                exception "does not support spatial arguments"
            }
        }

        // Keep two WHEN clauses and distinct input columns so CASE survives CaseWhenToIf.
        "order_qt_case_materialization_${kind}"("""with shapes as (
            select number as id,
                ${constructor}(if(number % 2 = 0, '${point1}', '${point2}')) as g1,
                ${constructor}(if(number % 2 = 0, '${point2}', '${point3}')) as g2,
                ${constructor}(if(number % 2 = 0, '${point3}', '${point1}')) as g3,
                ${constructor}(if(number % 2 = 0, null, '${point2}')) as nullable_g
            from numbers("number" = "6"))
            select id,
                ST_AsText(case when id % 3 = 0 then g1 when id % 3 = 1 then g2 else g3 end),
                ST_AsText(case when id % 3 = 0 then g1 when id % 3 = 1 then nullable_g else g3 end),
                ST_AsText(case when id % 3 = 0 then ${constructor}('${point1}')
                    when id % 3 = 1 then ${constructor}(null) else ${constructor}('${point3}') end)
            from shapes""")

        // 300 one-row batches cross the production analytic trim frontier of 257 blocks.
        def windowShape = { id -> """${constructor}(case when (${id}) % 7 = 0 then null
            when (${id}) % 2 = 0 then '${point1}' else '${point2}' end)""" }
        "qt_window_trim_${kind}"("""select /*+ SET_VAR(batch_size=1, parallel_pipeline_task_num=1) */
            count(*), count(first_shape), count(last_shape),
            sum(if(ST_AsText(first_shape) <=> ST_AsText(expected_first), 0, 1)),
            sum(if(ST_AsText(last_shape) <=> ST_AsText(expected_last), 0, 1))
            from (select number,
                first_value(${windowShape('number')}) over
                    (order by number rows between 1 preceding and current row) as first_shape,
                last_value(${windowShape('number')}) over
                    (order by number rows between 1 preceding and current row) as last_shape,
                ${windowShape('if(number = 0, 0, number - 1)')} as expected_first,
                ${windowShape('number')} as expected_last
                from numbers("number" = "300")) w""")
    }
    qt_ordinary_min_max """select min(number), max(number), count(distinct number)
        from numbers('number'='3')"""
    qt_ordinary_nullif """select count(v), sum(v) from
        (select nullif(number, number % 2) v from numbers('number'='3')) t"""


    // Closest-edge queries include polygon interiors; a hole remains outside the polygon.
    order_qt_geography_interior_zero_distance """select id,
        ST_Distance(shape, polygon) = 0, ST_Distance(polygon, shape) = 0,
        ST_DWithin(shape, polygon, 0), ST_DWithin(polygon, shape, 0)
        from (select id, ST_GeogFromWKB(shape_wkb) shape,
            ST_GeogFromWKB(polygon_wkb) polygon from (
            select 0 id, '010100000000000000000014400000000000001440' shape_wkb, '010300000001000000050000000000000000000000000000000000000000000000000024400000000000000000000000000000244000000000000024400000000000000000000000000000244000000000000000000000000000000000' polygon_wkb
            union all
            select 1 id, '0102000000020000000000000000000040000000000000004000000000000020400000000000002040' shape_wkb, '010300000001000000050000000000000000000000000000000000000000000000000024400000000000000000000000000000244000000000000024400000000000000000000000000000244000000000000000000000000000000000' polygon_wkb
            union all
            select 2 id, '010300000001000000050000000000000000000040000000000000004000000000000008400000000000000040000000000000084000000000000008400000000000000040000000000000084000000000000000400000000000000040' shape_wkb, '010300000001000000050000000000000000000000000000000000000000000000000024400000000000000000000000000000244000000000000024400000000000000000000000000000244000000000000000000000000000000000' polygon_wkb
            union all
            select 3 id, '010100000000000000000014400000000000001440' shape_wkb, '010300000002000000050000000000000000000000000000000000000000000000000024400000000000000000000000000000244000000000000024400000000000000000000000000000244000000000000000000000000000000000050000000000000000001040000000000000104000000000000010400000000000001840000000000000184000000000000018400000000000001840000000000000104000000000000010400000000000001040' polygon_wkb
        ) wkb) pairs order by id"""

    // Distinct raw coordinates must not become coincident after binary64 S2 conversion.
    order_qt_geography_raw_point_distance """select id,
        ST_Distance(a, b) > 0, ST_Distance(b, a) > 0,
        ST_Distance(a, b) = ST_Distance(b, a), ST_DWithin(a, b, 0), ST_DWithin(b, a, 0)
        from (select id, ST_GeogFromWKB(a_wkb) a, ST_GeogFromWKB(b_wkb) b from (
            select 0 id, '01010000000000000000004d400000000000000000' a_wkb, '01010000000100000000004d400000000000000000' b_wkb
            union all
            select 1 id, '010100000000000000000000000000000000004d40' a_wkb, '010100000000000000000000000100000000004d40' b_wkb
            union all
            select 2 id, '0101000000ffffffffff7f66400000000000000000' a_wkb, '010100000000000000008066c00000000000000000' b_wkb
            union all
            select 3 id, '010100000000000000000000000000000000000000' a_wkb, '010100000059f3f8c21f6ea5010000000000000000' b_wkb
            union all
            select 4 id, '010100000000000000008066400000000000000000' a_wkb, '010100000000000000008066c00000000000000000' b_wkb
            union all
            select 5 id, '010100000000000000000000000000000000805640' a_wkb, '01010000000000000000c05e400000000000805640' b_wkb
            union all
            select 6 id, '010100000000000000000000000000000000000000' a_wkb, '010100000000000000008066400000000000000000' b_wkb
            union all
            select 7 id, '010100000000000000000024400000000000804640' a_wkb, '010100000000000000000026400000000000004740' b_wkb
        ) points) shapes order by id"""

    // S2 zero or near-zero distance requires raw intersection evidence for every shape pair.
    for (List<String> pair : [
            // Raw crossing rounded to a positive distance, followed by a genuinely disjoint pair.
            ["01020000000200000000000000000000400000000000004d4000000000000000400000000000804d40",
             "010200000002000000ffffffffffffff3f3333333333734d4001000000000000403333333333734d40"],
            ["01020000000200000000000000000000000000000000000000000000000000f03f0000000000000000",
             "01020000000200000000000000000000001656e79eaf03d23c000000000000f03f1656e79eaf03d23c"],
            ["01010000000100000000004d400000000000000000",
             "0102000000020000000000000000004d4000000000000000000000000000804c40000000000000f0bf"],
            ["010100000000000000000000000100000000004d40",
             "01020000000200000000000000000000000000000000804c4000000000000000000000000000004d40"],
            ["01010000000100000000004d400000000000000000",
             "010300000001000000040000000000000000004d4000000000000000000000000000804c40000000000000f0bf0000000000004d40000000000000f0bf0000000000004d400000000000000000"],
            ["0101000000ffffffffffff1b400000000000802440",
             "010300000001000000050000000000000000001c40000000000000244000000000000020400000000000002440000000000000204000000000000026400000000000001c4000000000000026400000000000001c400000000000002440"],
            ["010100000000000000000000000000000000004d40",
             "01020000000200000000000000000000000100000000004d4000000000008066400000000000004dc0"],
            ["0102000000020000000000000000804c4000000000000000000000000000004d400000000000000000",
             "0102000000020000000100000000004d4000000000000000000000000000804d400000000000000000"],
            ["010300000001000000040000000000000000004d4000000000000000000000000000804c40000000000000f0bf0000000000004d40000000000000f0bf0000000000004d400000000000000000",
             "0102000000020000000100000000004d4000000000000000000000000000804d40000000000000f03f"],
            ["010300000001000000040000000000000000004d4000000000000000000000000000804c40000000000000f0bf0000000000004d40000000000000f0bf0000000000004d400000000000000000",
             "010300000001000000040000000100000000004d4000000000000000000000000000804d4000000000000000000000000000804d40000000000000f03f0100000000004d400000000000000000"]
    ]) {
        for (boolean reverse : [false, true]) {
            String left = pair[reverse ? 1 : 0]
            String right = pair[reverse ? 0 : 1]
            for (String function : ["ST_Distance", "ST_DWithin"]) {
                String threshold = function == "ST_DWithin" ? ", 0" : ""
                test {
                    sql """select ${function}(ST_GeogFromWKB('${left}'),
                        ST_GeogFromWKB('${right}')${threshold}) from numbers("number" = "1")"""
                    exception "ambiguous spherical"
                }
            }
        }
    }

    // Typed Geography topology and proximity, with raw ISO WKB fixtures.
    qt_geography_complete_contains """select ST_Contains(ST_GeogFromWKB('0102000000020000000000000000000000000000000000000000000000000000400000000000000000'), ST_GeogFromWKB('0102000000020000000000000000000000000000000000000000000000000000400000000000000000')), ST_Within(ST_GeogFromWKB('0102000000020000000000000000000000000000000000000000000000000000400000000000000000'), ST_GeogFromWKB('0102000000020000000000000000000000000000000000000000000000000000400000000000000000')), ST_Contains(ST_GeogFromWKB('010300000001000000050000000000000000000000000000000000000000000000000000400000000000000000000000000000004000000000000000400000000000000000000000000000004000000000000000000000000000000000'), ST_GeogFromWKB('0102000000020000000000000000000000000000000000000000000000000000400000000000000000')), ST_Contains(ST_GeogFromWKB('010300000001000000050000000000000000000000000000000000000000000000000000400000000000000000000000000000004000000000000000400000000000000000000000000000004000000000000000000000000000000000'), ST_GeogFromWKB('010200000002000000000000000000e03f000000000000e03f000000000000f83f000000000000e03f'))"""
    qt_geography_complete_touches """select ST_Touches(ST_GeogFromWKB('0102000000020000000000000000000000000000000000000000000000000000400000000000000000'), ST_GeogFromWKB('010200000002000000000000000000f03f000000000000f0bf000000000000f03f000000000000f03f')), ST_Touches(ST_GeogFromWKB('010300000001000000050000000000000000000000000000000000000000000000000000400000000000000000000000000000004000000000000000400000000000000000000000000000004000000000000000000000000000000000'), ST_GeogFromWKB('0102000000020000000000000000000000000000000000000000000000000000400000000000000000')), ST_Touches(ST_GeogFromWKB('010300000001000000050000000000000000000000000000000000000000000000000000400000000000000000000000000000004000000000000000400000000000000000000000000000004000000000000000000000000000000000'), ST_GeogFromWKB('010300000001000000050000000000000000000040000000000000000000000000000010400000000000000000000000000000104000000000000000400000000000000040000000000000004000000000000000400000000000000000')), ST_Touches(ST_GeogFromWKB('010300000001000000050000000000000000000040000000000000000000000000000010400000000000000000000000000000104000000000000000400000000000000040000000000000004000000000000000400000000000000000'), ST_GeogFromWKB('010300000001000000050000000000000000000000000000000000000000000000000000400000000000000000000000000000004000000000000000400000000000000000000000000000004000000000000000000000000000000000'))"""
    qt_geography_topological_equals """select ST_Equals(ST_GeogFromWKB('0102000000020000000000000000000000000000000000000000000000000000400000000000000000'), ST_GeogFromWKB('01020000000300000000000000000000400000000000000000000000000000f03f000000000000000000000000000000000000000000000000')), ST_Equals(ST_GeogFromWKB('010100000000000000008066400000000000000000'), ST_GeogFromWKB('010100000000000000008066c00000000000000000')), ST_Equals(ST_GeogFromWKB('0102000000020000000000000000002440000000000080464000000000000024400000000000004740'), ST_GeogFromWKB('0102000000030000000000000000002440000000000000474000000000000024400000000000c0464000000000000024400000000000804640')), ST_Equals(ST_GeogFromWKB('010300000001000000050000000000000000000000000000000000000000000000000000400000000000000000000000000000004000000000000000400000000000000000000000000000004000000000000000000000000000000000'), ST_GeogFromWKB('010300000001000000050000000000000000000040000000000000004000000000000000400000000000000000000000000000000000000000000000000000000000000000000000000000004000000000000000400000000000000040'))"""
    qt_geography_partial_overlap """select ST_Overlaps(ST_GeogFromWKB('0102000000020000000000000000000000000000000000000000000000000000400000000000000000'), ST_GeogFromWKB('010200000002000000000000000000f03f000000000000000000000000000008400000000000000000')), ST_Overlaps(ST_GeogFromWKB('0102000000020000000000000000000000000000000000000000000000000000400000000000000000'), ST_GeogFromWKB('010200000002000000000000000000f03f000000000000f0bf000000000000f03f000000000000f03f')), ST_Overlaps(ST_GeogFromWKB('0102000000020000000000000000000000000000000000000000000000000000400000000000000000'), ST_GeogFromWKB('0102000000020000000000000000000000000000000000000000000000000000400000000000000000')), ST_Overlaps(ST_GeogFromWKB('010300000001000000050000000000000000000000000000000000000000000000000000400000000000000000000000000000004000000000000000400000000000000000000000000000004000000000000000000000000000000000'), ST_GeogFromWKB('01030000000100000005000000000000000000f03f00000000000000000000000000000840000000000000000000000000000008400000000000000040000000000000f03f0000000000000040000000000000f03f0000000000000000')), ST_Overlaps(ST_GeogFromWKB('010300000001000000050000000000000000000000000000000000000000000000000000400000000000000000000000000000004000000000000000400000000000000000000000000000004000000000000000000000000000000000'), ST_GeogFromWKB('010300000001000000050000000000000000000040000000000000000000000000000010400000000000000000000000000000104000000000000000400000000000000040000000000000004000000000000000400000000000000000'))"""
    qt_geography_meridian_boundaries """select ST_Touches(ST_GeogFromWKB('010300000001000000050000000000000000002440000000000080464000000000000026400000000000804640000000000000264000000000000047400000000000002440000000000000474000000000000024400000000000804640'), ST_GeogFromWKB('01020000000200000000000000000024406666666666a6464000000000000024403333333333f34640')), ST_Contains(ST_GeogFromWKB('010300000001000000050000000000000000002440000000000080464000000000000026400000000000804640000000000000264000000000000047400000000000002440000000000000474000000000000024400000000000804640'), ST_GeogFromWKB('01020000000200000000000000000024406666666666a6464000000000000024403333333333f34640'))"""
    qt_geography_dwithin_zero """select ST_DWithin(ST_GeogFromWKB('0102000000020000000000000000000000000000000000000000000000000000400000000000000000'), ST_GeogFromWKB('010200000002000000000000000000f03f000000000000f0bf000000000000f03f000000000000f03f'), 0), ST_DWithin(ST_GeogFromWKB('010100000000000000008066400000000000000000'), ST_GeogFromWKB('010100000000000000008066c00000000000000000'), 0), ST_DWithin(ST_GeogFromWKB('01020000000200000000000000000000000000000000000000000000000000f03f0000000000000000'), ST_GeogFromWKB('010200000002000000000000000000000011ea2d819997713d000000000000f03f11ea2d819997713d'), 0)"""
    qt_geography_dwithin_threshold """select ST_DWithin(a,b,ST_Distance(a,b)-1), ST_DWithin(a,b,ST_Distance(a,b)), ST_DWithin(a,b,ST_Distance(a,b)+1) FROM (SELECT ST_GeogFromWKB('010100000000000000000000000000000000000000') a, ST_GeogFromWKB('0101000000000000000000f03f0000000000000000') b) points"""
    qt_geography_new_relation_nulls """select ST_Equals(ST_GeogFromWKB('0102000000020000000000000000000000000000000000000000000000000000400000000000000000'),CAST(NULL AS GEOGRAPHY)), ST_Overlaps(CAST(NULL AS GEOGRAPHY),ST_GeogFromWKB('0102000000020000000000000000000000000000000000000000000000000000400000000000000000')), ST_DWithin(ST_GeogFromWKB('0102000000020000000000000000000000000000000000000000000000000000400000000000000000'),ST_GeogFromWKB('0102000000020000000000000000000000000000000000000000000000000000400000000000000000'),CAST(NULL AS DOUBLE))"""
    order_qt_geography_dwithin_dynamic_radius """select number, ST_DWithin(ST_GeogFromWKB('010100000000000000000000000000000000000000'), ST_GeogFromWKB('0101000000000000000000f03f0000000000000000'), number * 100000) from numbers('number'='3') order by number"""
    test {
        sql "select ST_DWithin('not_wkb','not_wkb',1)"
        exception "requires typed spatial arguments"
    }
    test {
        sql "select ST_Equals('not_wkb','not_wkb')"
        exception "requires typed spatial arguments"
    }
    test {
        sql "select ST_Overlaps('not_wkb','not_wkb')"
        exception "requires typed spatial arguments"
    }
    test {
        sql "select ST_DWithin(ST_GeogFromWKB('010100000000000000000000000000000000000000'), ST_GeogFromWKB('010100000000000000000000000000000000000000'), if(number=0, 0, -1)) from numbers('number'='2')"
        exception "finite and nonnegative"
    }
    test {
        sql "select ST_Equals(ST_GeogFromWKB('010300000000000000'), ST_GeogFromWKB('010100000000000000000000000000000000000000'))"
        exception "does not support this Geography WKB shape"
    }
    test {
        sql "select ST_Equals(ST_GeogFromWKB('01E9030000000000000000F03F00000000000000400000000000000840'), ST_GeogFromWKB('010100000000000000000000000000000000000000'))"
        exception "WKB dimensions or embedded SRID are not supported"
    }
    test {
        sql "select ST_Equals(ST_GeogFromWKB('0104000000010000000101000000000000000000F03F0000000000000040'), ST_GeogFromWKB('010100000000000000000000000000000000000000'))"
        exception "does not support this Geography WKB shape"
    }
    test {
        sql "select ST_Overlaps(ST_GeogFromWKB('010300000000000000'), ST_GeogFromWKB('010100000000000000000000000000000000000000'))"
        exception "does not support this Geography WKB shape"
    }
    test {
        sql "select ST_Overlaps(ST_GeogFromWKB('01E9030000000000000000F03F00000000000000400000000000000840'), ST_GeogFromWKB('010100000000000000000000000000000000000000'))"
        exception "WKB dimensions or embedded SRID are not supported"
    }
    test {
        sql "select ST_Overlaps(ST_GeogFromWKB('0104000000010000000101000000000000000000F03F0000000000000040'), ST_GeogFromWKB('010100000000000000000000000000000000000000'))"
        exception "does not support this Geography WKB shape"
    }
    test {
        sql "select ST_DWithin(ST_GeogFromWKB('010300000000000000'), ST_GeogFromWKB('010100000000000000000000000000000000000000'), 1)"
        exception "does not support this Geography WKB shape"
    }
    test {
        sql "select ST_DWithin(ST_GeogFromWKB('01E9030000000000000000F03F00000000000000400000000000000840'), ST_GeogFromWKB('010100000000000000000000000000000000000000'), 1)"
        exception "WKB dimensions or embedded SRID are not supported"
    }
    test {
        sql "select ST_DWithin(ST_GeogFromWKB('0104000000010000000101000000000000000000F03F0000000000000040'), ST_GeogFromWKB('010100000000000000000000000000000000000000'), 1)"
        exception "does not support this Geography WKB shape"
    }
    // Raw Geometry keeps its own identity and is not silently treated as default Geography.
    for (String function : ["ST_Equals", "ST_Overlaps", "ST_DWithin"]) {
        String arguments = "ST_GeometryFromWKBTyped('0101000000000000000000F03F0000000000000040'), " +
                "ST_GeometryFromWKBTyped('0101000000000000000000F03F0000000000000040')" +
                (function == "ST_DWithin" ? ", 1" : "")
        test {
            sql "select ${function}(${arguments})"
            exception "Spatial calculation does not support typed GEOMETRY"
        }
    }
    // Same raw-degree great circle after a rotation; nearby distinct curves stay distinct.
    qt_geography_rotated_raw_arc """select ST_Equals(a, b), ST_Contains(a, b),
        ST_Contains(b, a), ST_Within(a, b), ST_Within(b, a), ST_Equals(a, c)
        from (select ST_GeogFromWKB('010200000002000000000000000080464000000000008046c00000000000e060400000000000804640') a,
            ST_GeogFromWKB('010200000003000000000000000080464000000000008046c0000000000080564000000000000000000000000000e060400000000000804640') b,
            ST_GeogFromWKB('010200000003000000000000000080464000000000008046c000000000008056401656e79eaf03d23c0000000000e060400000000000804640') c) shapes"""
    // A retraced closed line has an empty boundary; split internal nodes remain interior.
    qt_geography_retraced_atomic_edges """select ST_Intersects(a, b), ST_Contains(a, b),
        ST_Within(b, a), ST_Distance(a, b) = 0, ST_DWithin(a, b, 0),
        ST_Touches(a, c), ST_Touches(a, d)
        from (select ST_GeogFromWKB('010200000003000000000000000000244000000000000000000000000000002440000000000000f03f00000000000024400000000000000000') a,
            ST_GeogFromWKB('0102000000030000000000000000002440000000000000d03f0000000000002440000000000000e03f0000000000002440000000000000e83f') b,
            ST_GeogFromWKB('0102000000020000000000000000002240000000000000000000000000000026400000000000000000') c,
            ST_GeogFromWKB('0102000000020000000000000000002240000000000000000000000000000024400000000000000000') d) shapes"""

    qt_geography_near_antipodal_point """select
        ST_Intersects(ST_GeogFromWKB('010200000002000000fcffffffff7f46c000000000008046c0ffffffffffdf60400000000000804640'), ST_GeogFromWKB('010100000000000000008046400000000000000000')), ST_Intersects(ST_GeogFromWKB('010100000000000000008046400000000000000000'), ST_GeogFromWKB('010200000002000000fcffffffff7f46c000000000008046c0ffffffffffdf60400000000000804640')),
        ST_Disjoint(ST_GeogFromWKB('010200000002000000fcffffffff7f46c000000000008046c0ffffffffffdf60400000000000804640'), ST_GeogFromWKB('010100000000000000008046400000000000000000')), ST_Contains(ST_GeogFromWKB('010200000002000000fcffffffff7f46c000000000008046c0ffffffffffdf60400000000000804640'), ST_GeogFromWKB('010100000000000000008046400000000000000000')), ST_Within(ST_GeogFromWKB('010100000000000000008046400000000000000000'), ST_GeogFromWKB('010200000002000000fcffffffff7f46c000000000008046c0ffffffffffdf60400000000000804640')),
        ST_Touches(ST_GeogFromWKB('010200000002000000fcffffffff7f46c000000000008046c0ffffffffffdf60400000000000804640'), ST_GeogFromWKB('010100000000000000008046400000000000000000')), ST_Touches(ST_GeogFromWKB('010200000002000000fcffffffff7f46c000000000008046c0ffffffffffdf60400000000000804640'), ST_GeogFromWKB('0101000000fcffffffff7f46c000000000008046c0')),
        ST_Intersects(ST_GeogFromWKB('010200000002000000fcffffffff7f46c000000000008046c0ffffffffffdf60400000000000804640'), ST_GeogFromWKB('010100000000000000008046401656e79eaf03d23c'))"""
    qt_geography_circle_coverage """select ST_Equals(ST_GeogFromWKB('01020000000500000000000000004065c000000000000000000000000000004ec000000000000000000000000000004e4000000000000000000000000000406540000000000000000000000000004065c00000000000000000'), ST_GeogFromWKB('010200000004000000000000000000000000000000000000000000000000005e4000000000000000000000000000005ec0000000000000000000000000000000000000000000000000')), ST_Equals(ST_GeogFromWKB('010200000004000000000000000000000000000000000000000000000000005e4000000000000000000000000000005ec0000000000000000000000000000000000000000000000000'), ST_GeogFromWKB('01020000000500000000000000004065c000000000000000000000000000004ec000000000000000000000000000004e4000000000000000000000000000406540000000000000000000000000004065c00000000000000000')),
        ST_Intersects(ST_GeogFromWKB('01020000000600000000000000000054c0000000000000000000000000008051c0000000000000000000000000008051c00000000000002440000000000080514000000000000024400000000000805140000000000000000000000000000054400000000000000000'), ST_GeogFromWKB('010200000002000000000000000000f0bf0000000000000000000000000000f03f0000000000000000')), ST_Contains(ST_GeogFromWKB('01020000000600000000000000000054c0000000000000000000000000008051c0000000000000000000000000008051c00000000000002440000000000080514000000000000024400000000000805140000000000000000000000000000054400000000000000000'), ST_GeogFromWKB('010200000002000000000000000000f0bf0000000000000000000000000000f03f0000000000000000'))"""
    // Proximity must use the same raw arc with or without an explicit midpoint.
    qt_geography_near_antipodal_proximity """select
        ST_Distance(a, p) > 0 and ST_Distance(a, p) < 0.112,
        abs(ST_Distance(a, p) - ST_Distance(b, p)) < 0.000001,
        abs(ST_Distance(p, a) - ST_Distance(p, b)) < 0.000001,
        ST_DWithin(a, p, 1), ST_DWithin(p, a, 1),
        ST_DWithin(b, p, 1), ST_DWithin(p, b, 1),
        ST_DWithin(a, p, 0), ST_DWithin(p, a, 0)
        from (select ST_GeogFromWKB('010200000002000000fcffffffff7f46c000000000008046c0ffffffffffdf60400000000000804640') a,
            ST_GeogFromWKB('010200000003000000fcffffffff7f46c000000000008046c000000000008046400000000000000000ffffffffffdf60400000000000804640') b,
            ST_GeogFromWKB('010100000000000000008046408dedb5a0f7c6b03e') p) shapes"""

    // Equivalent raw ring subdivision must preserve interior and boundary predicates.
    order_qt_geography_stable_polygon_interior """select
        ST_Contains(a, p), ST_Contains(b, p), ST_Within(p, a), ST_Within(p, b),
        ST_Intersects(a, p), ST_Intersects(p, a), ST_Disjoint(a, p), ST_Disjoint(p, a),
        ST_Touches(a, p), ST_Contains(a, q), ST_Contains(a, m), ST_Touches(a, m),
        ST_Contains(a, l), ST_Contains(b, l), ST_Equals(a, b), ST_Overlaps(a, b),
        ST_Contains(t, s), ST_Contains(t, p)
        from (select ST_GeogFromWKB('01030000000100000004000000fcffffffff7f46c000000000008046c0ffffffffffdf6040000000000080464000000000008046400000000000804640fcffffffff7f46c000000000008046c0') a,
            ST_GeogFromWKB('01030000000100000005000000fcffffffff7f46c000000000008046c000000000008046400000000000000000ffffffffffdf6040000000000080464000000000008046400000000000804640fcffffffff7f46c000000000008046c0') b,
            ST_GeogFromWKB('010100000000000000008046408dedb5a0f7c6b03e') p,
            ST_GeogFromWKB('010100000000000000008046408dedb5a0f7c6b0be') q,
            ST_GeogFromWKB('010100000000000000008046400000000000000000') m,
            ST_GeogFromWKB('01020000000200000000000000008046408dedb5a0f7c6b03e00000000008046408dedb5a0f7c6c03e') l,
            ST_GeogFromWKB('01030000000100000004000000fcffffffff7f46c000000000008046c0ffffffffffdf6040000000000080464000000000008046408dedb5a0f7c6b03efcffffffff7f46c000000000008046c0') t,
            ST_GeogFromWKB('010100000000000000008046408dedb5a0f7c6a03e') s) shapes"""

    // Area uses the same minor arcs whether the near-antipodal edge is subdivided or reversed.
    order_qt_geography_stable_polygon_area """select
        abs(ST_Area_Square_Meters(a) / ST_Area_Square_Meters(b) - 1) < 1e-12,
        abs(ST_Area_Square_Km(a) / ST_Area_Square_Km(b) - 1) < 1e-12,
        abs(ST_Area_Square_Meters(a) / ST_Area_Square_Meters(c) - 1) < 1e-12,
        abs(ST_Area_Square_Meters(a) / (ST_Area_Square_Km(a) * 1000000) - 1) < 1e-12
        from (select ST_GeogFromWKB('01030000000100000004000000fcffffffff7f46c000000000008046c0ffffffffffdf6040000000000080464000000000008046400000000000804640fcffffffff7f46c000000000008046c0') a,
            ST_GeogFromWKB('01030000000100000005000000fcffffffff7f46c000000000008046c000000000008046400000000000000000ffffffffffdf6040000000000080464000000000008046400000000000804640fcffffffff7f46c000000000008046c0') b,
            ST_GeogFromWKB('01030000000100000004000000fcffffffff7f46c000000000008046c000000000008046400000000000804640ffffffffffdf60400000000000804640fcffffffff7f46c000000000008046c0') c) shapes"""
    order_qt_geography_near_antipodal_bearing """select ST_Azimuth(a, b) = 0,
        ST_Azimuth(b, a) = 0, abs(ST_Azimuth(a, c) - pi()) < 1e-14,
        ST_Angle(n, a, b) = 0, abs(ST_Angle(n, a, c) - pi()) < 1e-14
        from (select ST_GeogFromWKB('010100000000000000000000000000000000804640') a,
            ST_GeogFromWKB('01010000000000000000806640ffffffffff7f46c0') b,
            ST_GeogFromWKB('010100000000000000008066c001000000008046c0') c,
            ST_GeogFromWKB('010100000000000000000000000000000000004740') n) shapes"""

    // Sub-bound proximity is not evidence of raw line/shell contact. These separated
    // parallel arcs retain distinct S2 endpoints, unlike rounded endpoint collisions.
    def proximityPolygonWkb = '0103000000010000000500000000000000000000000000000000000000000000000000f03f0000000000000000000000000000f03f000000000000f03f0000000000000000000000000000f03f00000000000000000000000000000000'
    [
        ['01020000000200000000000000000000000000000000000000000000000000f03f0000000000000000',
         '01020000000200000000000000000000001656e79eaf03d23c000000000000f03f1656e79eaf03d23c'],
        [proximityPolygonWkb,
         '010200000002000000000000000000d03f1656e79eaf03d2bc000000000000e83f1656e79eaf03d2bc'],
        [proximityPolygonWkb,
         '01030000000100000005000000000000000000d03f000000000000f0bf000000000000e83f000000000000f0bf000000000000e83f1656e79eaf03d2bc000000000000d03f1656e79eaf03d2bc000000000000d03f000000000000f0bf']
    ].each { pair ->
        for (String function : ['ST_Intersects', 'ST_Disjoint']) {
            for (boolean reverse : [false, true]) {
                test {
                    sql "select ${function}(ST_GeogFromWKB('${pair[reverse ? 1 : 0]}'), ST_GeogFromWKB('${pair[reverse ? 0 : 1]}'))"
                    exception 'ambiguous spherical nonpoint proximity'
                }
            }
        }
    }

    // Distinct raw endpoints can collide after degrees-to-radians conversion.
    // A positive threshold cannot replace a missing distance precision certificate.
    for (String expression : ["ST_DWithin(p, l, 1)", "ST_DWithin(l, p, 1)"]) {
        test {
            sql """select ${expression} from (select
                ST_GeogFromWKB('010100000000000000000000000000000000004d40') p,
                ST_GeogFromWKB('01020000000200000000000000000000000100000000004d4000000000008066400000000000004dc0') l
                from numbers("number" = "1")) shapes"""
            exception "ambiguous spherical"
        }
    }
    order_qt_geography_rounded_endpoint_identity """select
        ST_Intersects(p, l), ST_Intersects(l, p), ST_Disjoint(p, l),
        ST_Touches(p, l), ST_Contains(l, p), ST_Within(p, l), ST_Touches(e, l), ST_Equals(p, e)
        from (select ST_GeogFromWKB('010100000000000000000000000000000000004d40') p,
            ST_GeogFromWKB('01020000000200000000000000000000000100000000004d4000000000008066400000000000004dc0') l,
            ST_GeogFromWKB('010100000000000000000000000100000000004d40') e) shapes"""
    // Admit the same tiny hole with an original, subdivided or reversed near-antipodal shell.
    order_qt_geography_stable_hole_admission """select
        ST_Intersects(a, p), ST_Intersects(p, a), ST_Intersects(b, p), ST_Intersects(c, p),
        ST_Contains(a, q), ST_Contains(b, q), ST_Contains(c, q), ST_Touches(a, v),
        ST_Distance(a, p) > 0, ST_Distance(p, a) > 0, ST_DWithin(a, p, 1),
        abs(ST_Area_Square_Meters(a) / ST_Area_Square_Meters(b) - 1) < 1e-12,
        abs(ST_Area_Square_Km(a) / ST_Area_Square_Km(c) - 1) < 1e-12
        from (select ST_GeogFromWKB('01030000000200000004000000fcffffffff7f46c000000000008046c0ffffffffffdf6040000000000080464000000000008046400000000000804640fcffffffff7f46c000000000008046c0040000006b4029ffff7f4640314514eef032ae3e95bfd60000804640314514eef032ae3e000000000080464082b861ca7674b23e6b4029ffff7f4640314514eef032ae3e') a,
            ST_GeogFromWKB('01030000000200000005000000fcffffffff7f46c000000000008046c000000000008046400000000000000000ffffffffffdf6040000000000080464000000000008046400000000000804640fcffffffff7f46c000000000008046c0040000006b4029ffff7f4640314514eef032ae3e95bfd60000804640314514eef032ae3e000000000080464082b861ca7674b23e6b4029ffff7f4640314514eef032ae3e') b,
            ST_GeogFromWKB('01030000000200000004000000fcffffffff7f46c000000000008046c000000000008046400000000000804640ffffffffffdf60400000000000804640fcffffffff7f46c000000000008046c0040000006b4029ffff7f4640314514eef032ae3e95bfd60000804640314514eef032ae3e000000000080464082b861ca7674b23e6b4029ffff7f4640314514eef032ae3e') c,
            ST_GeogFromWKB('010100000000000000008046408dedb5a0f7c6b03e') p,
            ST_GeogFromWKB('010100000000000000008046408dedb5a0f7c6a03e') q,
            ST_GeogFromWKB('0101000000000000000080464082b861ca7674b23e') v) shapes"""

    // Preserve a valid raw minor arc even when endpoint conversion yields antipodal vectors.
    order_qt_geography_stable_line_admission """select
        ST_Distance(a, p) = 0, ST_Distance(p, a) = 0, ST_Distance(c, p) = 0,
        ST_DWithin(a, p, 0), ST_DWithin(p, a, 0), ST_DWithin(c, p, 1),
        abs(ST_Length(a) - ST_Length(b)) < 0.000001,
        abs(ST_Length(c) - ST_Length(b)) < 0.000001,
        ST_Contains(a, p), ST_Within(p, a), ST_Touches(a, p), ST_Equals(a, b),
        ST_Area_Square_Meters(a) = 0, ST_Area_Square_Km(c) = 0
        from (select ST_GeogFromWKB('0102000000020000000000000000003e400000000000004d400000000000c062c00100000000004dc0') a,
            ST_GeogFromWKB('0102000000030000000000000000003e400000000000004d400000000000003e4000000000008056c00000000000c062c00100000000004dc0') b,
            ST_GeogFromWKB('0102000000020000000000000000c062c00100000000004dc00000000000003e400000000000004d40') c,
            ST_GeogFromWKB('0101000000000000000000000000000000008056c0') p) shapes"""
    // Distinct raw extents stay unequal even when their endpoints round to one S2Point.
    order_qt_geography_unequal_rounded_line_extents """select id,
        ST_Equals(a, b), ST_Equals(b, a), ST_Intersects(a, p), ST_Intersects(b, p),
        ST_Equals(a, c), ST_Equals(c, a)
        from (
            select 1 id,
                ST_GeogFromWKB('01020000000200000000000000000000000000000000004d4000000000000000000000000000804d40') a,
                ST_GeogFromWKB('01020000000200000000000000000000000100000000004d4000000000000000000000000000804d40') b,
                ST_GeogFromWKB('01020000000300000000000000000000000000000000004d4000000000000000000100000000004d4000000000000000000000000000804d40') c,
                ST_GeogFromWKB('010100000000000000000000000000000000004d40') p
            union all select 2,
                ST_GeogFromWKB('01020000000200000000000000000000000000000000004d40000000000000f03f0000000000804d40'),
                ST_GeogFromWKB('01020000000200000000000000000000000100000000004d40000000000000f03f0000000000804d40'),
                ST_GeogFromWKB('010200000002000000000000000000f03f0000000000804d4000000000000000000000000000004d40'),
                ST_GeogFromWKB('010100000000000000000000000000000000004d40')
            union all select 3,
                ST_GeogFromWKB('0102000000020000000000000000004d4000000000000000000000000000804d400000000000000000'),
                ST_GeogFromWKB('0102000000020000000100000000004d4000000000000000000000000000804d400000000000000000'),
                ST_GeogFromWKB('0102000000030000000000000000004d4000000000000000000100000000004d4000000000000000000000000000804d400000000000000000'),
                ST_GeogFromWKB('01010000000000000000004d400000000000000000')
        ) shapes order by id"""
    // Directional coverage and positive overlap must retain raw edges that round to one S2 point.
    order_qt_geography_raw_line_coverage """select id,
        ST_Contains(a, b), ST_Contains(b, a), ST_Within(a, b), ST_Within(b, a),
        ST_Overlaps(a, b), ST_Overlaps(b, a)
        from (select ST_GeogFromWKB('01020000000200000000000000000000000000000000004d4000000000000000000000000000804d40') a) left_shape
        cross join (
            select 1 id, ST_GeogFromWKB('01020000000200000000000000000000000100000000004d4000000000000000000000000000804d40') b
            union all select 2, ST_GeogFromWKB('01020000000200000000000000000000000100000000004d4000000000000000000000000000004e40')
            union all select 3, ST_GeogFromWKB('01020000000200000000000000000000000000000000804c4000000000000000000100000000004d40')
            union all select 4, ST_GeogFromWKB('01020000000300000000000000000000000000000000804d4000000000000000000100000000004d4000000000000000000000000000004d40')
        ) right_shape order by id"""
    // Raw polygon boundaries remain unequal even when S2 cannot distinguish the regions.
    order_qt_geography_polygon_raw_identity """select ST_Equals(a, b), ST_Equals(b, a),
        ST_Contains(a, c), ST_Within(c, a), ST_Equals(d, e),
        ST_Contains(d, e), ST_Contains(e, d)
        from (select ST_GeogFromWKB('0103000000010000000400000000000000000000000000000000004d40000000000000f03f0000000000804d40000000000000f0bf0000000000804d4000000000000000000000000000004d40') a,
            ST_GeogFromWKB('0103000000010000000400000000000000000000000100000000004d40000000000000f03f0000000000804d40000000000000f0bf0000000000804d4000000000000000000100000000004d40') b,
            ST_GeogFromWKB('0103000000010000000400000000000000000000000000000000404d40000000000000d03f6666666666664d40000000000000d0bf6666666666664d4000000000000000000000000000404d40') c,
            ST_GeogFromWKB('0103000000010000000400000000000000000000000000000000004d4000000000000000000000000000804d40000000000000f03f0000000000804d4000000000000000000000000000004d40') d,
            ST_GeogFromWKB('0103000000010000000500000000000000000000000000000000004d4000000000000000000100000000004d4000000000000000000000000000804d40000000000000f03f0000000000804d4000000000000000000000000000004d40') e) shapes"""
    for (String function : ["ST_Contains", "ST_Within", "ST_Overlaps"]) {
        for (boolean reverse : [false, true]) {
            String left = reverse ? '0103000000010000000400000000000000000000000100000000004d40000000000000f03f0000000000804d40000000000000f0bf0000000000804d4000000000000000000100000000004d40' : '0103000000010000000400000000000000000000000000000000004d40000000000000f03f0000000000804d40000000000000f0bf0000000000804d4000000000000000000000000000004d40'
            String right = reverse ? '0103000000010000000400000000000000000000000000000000004d40000000000000f03f0000000000804d40000000000000f0bf0000000000804d4000000000000000000000000000004d40' : '0103000000010000000400000000000000000000000100000000004d40000000000000f03f0000000000804d40000000000000f0bf0000000000804d4000000000000000000100000000004d40'
            test {
                sql "select ${function}(ST_GeogFromWKB('${left}'), ST_GeogFromWKB('${right}'))"
                exception "distinct raw Polygon boundaries with the same spherical representation"
            }
        }
    }
    order_qt_geography_raw_line_contacts """select id, ST_Touches(a, b), ST_Touches(b, a)
        from (
            select 1 id, ST_GeogFromWKB('01020000000200000000000000000000000000000000804c4000000000000000000000000000004d40') a,
                ST_GeogFromWKB('01020000000200000000000000000000000100000000004d4000000000000000000000000000804d40') b
            union all select 2, ST_GeogFromWKB('01020000000200000000000000000000000000000000804c4000000000000000000000000000004d40'), ST_GeogFromWKB('01020000000200000000000000000000000000000000004d4000000000000000000000000000804d40')
            union all select 3, ST_GeogFromWKB('01020000000200000000000000000000000000000000804c4000000000000000000000000000004d40'), ST_GeogFromWKB('010200000003000000000000000000f0bf0000000000004d4000000000000000000000000000004d40000000000000f03f0000000000004d40')
            union all select 4, ST_GeogFromWKB('01020000000200000000000000008066400000000000804c4000000000008066400000000000004d40'), ST_GeogFromWKB('01020000000200000000000000008066c00000000000004d4000000000008066c00000000000804d40')
            union all select 5, ST_GeogFromWKB('0102000000020000000000000000000000000000000040564000000000000000000000000000805640'), ST_GeogFromWKB('0102000000020000000000000000805640000000000080564000000000008056400000000000405640')
            union all select 6, ST_GeogFromWKB('01020000000200000000000000000000000000000000804c4000000000000000000100000000004d40'), ST_GeogFromWKB('01020000000200000000000000000000000000000000004d4000000000000000000000000000804d40')
        ) shapes order by id"""
    // Polygon contacts require a shared raw boundary node, not only a rounded S2 coincidence.
    qt_geography_raw_polygon_contacts """select id, ST_Touches(a,b), ST_Touches(b,a) from (
            select 1 as id, ST_GeogFromWKB('01020000000200000000000000000000000000000000804c4000000000000000000000000000004d40') as a, ST_GeogFromWKB('0103000000010000000400000000000000000000000100000000004d40000000000000f03f0000000000804d40000000000000f0bf0000000000804d4000000000000000000100000000004d40') as b
            union all select 2, ST_GeogFromWKB('0103000000010000000400000000000000000000000000000000004d40000000000000f03f0000000000804c40000000000000f0bf0000000000804c4000000000000000000000000000004d40'), ST_GeogFromWKB('0103000000010000000400000000000000000000000100000000004d40000000000000f03f0000000000804d40000000000000f0bf0000000000804d4000000000000000000100000000004d40')
            union all select 3, ST_GeogFromWKB('01020000000200000000000000000000000000000000804c4000000000000000000100000000004d40'), ST_GeogFromWKB('0103000000010000000400000000000000000000000100000000004d40000000000000f03f0000000000804d40000000000000f0bf0000000000804d4000000000000000000100000000004d40')
            union all select 4, ST_GeogFromWKB('01020000000200000000000000000000000000000000404d4000000000000000000000000000c04d40'), ST_GeogFromWKB('0103000000010000000500000000000000000000000000000000004d4000000000000000000000000000004e40000000000000f03f0000000000004e40000000000000f03f0000000000004d4000000000000000000000000000004d40')
            union all select 5, ST_GeogFromWKB('0102000000020000000000000000000000000000000080564000000000008056400000000000805640'), ST_GeogFromWKB('0103000000010000000400000000000000000000000000000000805640000000000000000000000000000054400000000000805640000000000000544000000000000000000000000000805640')
        ) shapes order by id"""
    test {
        sql "select ST_Touches(ST_GeogFromWKB('01020000000200000000000000000000000000000000804c4000000000000000000100000000004d40'),ST_GeogFromWKB('0103000000010000000400000000000000000000000000000000004d40000000000000f03f0000000000804d40000000000000f0bf0000000000804d4000000000000000000000000000004d40'))"
        exception "collapsed raw line edges outside the Polygon boundary"
    }
    test {
        sql "select ST_Touches(ST_GeogFromWKB('0103000000010000000400000000000000000000000000000000004d40000000000000f03f0000000000804d40000000000000f0bf0000000000804d4000000000000000000000000000004d40'),ST_GeogFromWKB('01020000000200000000000000000000000000000000804c4000000000000000000100000000004d40'))"
        exception "collapsed raw line edges outside the Polygon boundary"
    }
    // S2-positive rounded Polygon contact still needs an independent raw witness.
    def roundedContactPolygon = "ST_GeogFromWKB('0103000000010000000400000000000000000000000100000000004d40000000000000f03f0000000000804d40000000000000f0bf0000000000804d4000000000000000000100000000004d40')"
    for (String other : [
            '01020000000200000000000000000000000000000000804c4000000000000000000000000000004d40',
            '0103000000010000000400000000000000000000000000000000004d40000000000000f03f0000000000804c40000000000000f0bf0000000000804c4000000000000000000000000000004d40']) {
        for (String function : ["ST_Intersects", "ST_Disjoint"]) {
            for (boolean reverse : [false, true]) {
                def otherShape = "ST_GeogFromWKB('${other}')"
                test {
                    sql "select ${function}(${reverse ? otherShape : roundedContactPolygon}, ${reverse ? roundedContactPolygon : otherShape})"
                    exception "ambiguous spherical Polygon boundary"
                }
            }
        }
    }
    // Keep true contact, a later strict-interior vertex, noded crossing and ordinary
    // crossing/containment, holes, date-line/pole aliases and boundary subdivision.
    def polygonIntersectionWitnesses = [
        ['0103000000010000000400000000000000000000000100000000004d40000000000000f03f0000000000804d40000000000000f0bf0000000000804d4000000000000000000100000000004d40', '01020000000300000000000000000000000000000000804c4000000000000000000000000000004d40000000000000f03f0000000000804d40'],
        ['0103000000010000000400000000000000000000000100000000004d40000000000000f03f0000000000804d40000000000000f0bf0000000000804d4000000000000000000100000000004d40', '01020000000200000000000000000000000000000000004d409a9999999999b93f6666666666664d40'],
        ['0103000000010000000400000000000000000000000100000000004d40000000000000f03f0000000000804d40000000000000f0bf0000000000804d4000000000000000000100000000004d40', '01020000000300000000000000000000000000000000804c4000000000000000000000000000004d4000000000000000000000000000404d40'],
        ['0103000000010000000400000000000000000000000100000000004d40000000000000f03f0000000000804d40000000000000f0bf0000000000804d4000000000000000000100000000004d40', '0103000000010000000400000000000000000000000000000000004d40000000000000f03f0000000000804c40000000000000f03f0000000000804d4000000000000000000000000000004d40'],
        ['0103000000010000000400000000000000000000000100000000004d40000000000000f03f0000000000804d40000000000000f0bf0000000000804d4000000000000000000100000000004d40', '0103000000010000000400000000000000000000000000000000004d409a9999999999b93f6666666666664d409a9999999999b9bf6666666666664d4000000000000000000000000000004d40'],
        ['010300000001000000050000000000000000000000000000000000000000000000000000400000000000000000000000000000004000000000000000400000000000000000000000000000004000000000000000000000000000000000', '010200000002000000000000000000f0bf000000000000f03f0000000000000840000000000000f03f'],
        ['010300000001000000050000000000000000000000000000000000000000000000000000400000000000000000000000000000004000000000000000400000000000000000000000000000004000000000000000000000000000000000', '010200000002000000000000000000e03f000000000000e03f000000000000f83f000000000000e03f'],
        ['0103000000020000000500000000000000000000c000000000000000c0000000000000004000000000000000c00000000000000040000000000000004000000000000000c0000000000000004000000000000000c000000000000000c0050000000000000000000000000000000000f0bf0000000000000000000000000000f03f000000000000f03f000000000000f03f000000000000f03f000000000000f0bf0000000000000000000000000000f0bf', '010200000002000000000000000000e03f000000000000000000000000000000000000000000000000'],
        ['0103000000010000000400000000000000008066400000000000004d4000000000006066c00000000000804d4000000000006066c00000000000804c4000000000008066400000000000004d40', '01020000000200000000000000008066c00000000000804c4000000000008066c00000000000804d40'],
        ['0103000000010000000400000000000000000000000000000000805640000000000000000000000000000054400000000000805640000000000000544000000000000000000000000000805640', '0102000000020000000000000000000000000000000080564000000000008056400000000000805640'],
        ['0103000000010000000500000000000000000000000000000000004d40000000000000f03f0000000000004d40000000000000f03f0000000000804d4000000000000000000000000000804d4000000000000000000000000000004d40', '0103000000010000000600000000000000000000000000000000004d4000000000000000000100000000004d4000000000000000000000000000804d40000000000000f0bf0000000000804d40000000000000f0bf0000000000004d4000000000000000000000000000004d40']
    ]
    def polygonIntersectionWitnessRows = polygonIntersectionWitnesses.withIndex().collect { pair, id ->
        "select ${id} id, ST_GeogFromWKB('${pair[0]}') a, ST_GeogFromWKB('${pair[1]}') b"
    }.join(" union all ")
    order_qt_geography_rounded_polygon_intersection_witnesses """select id,
        ST_Intersects(a,b), ST_Intersects(b,a), ST_Disjoint(a,b), ST_Disjoint(b,a)
        from (${polygonIntersectionWitnessRows}) shapes order by id"""

    // Rounded boundaries cannot establish the original interior relationship.
    def roundedInteriorPolygon = "ST_GeogFromWKB('010300000001000000040000000000000000004d4000000000000000000000000000804d40000000000000f0bf0000000000004d40000000000000f03f0000000000004d400000000000000000')"
    def roundedInteriorLine = "ST_GeogFromWKB('0102000000020000000100000000004d4000000000000000000000000000004d40000000000000f03f')"
    def roundedPartialLine = "ST_GeogFromWKB('0102000000030000000100000000004d40000000000000f0bf0100000000004d4000000000000000400000000000004d40000000000000f03f')"
    def roundedOtherPolygon = "ST_GeogFromWKB('010300000001000000040000000100000000004d4000000000000000000000000000004d40000000000000f03f0000000000804c4000000000000000000100000000004d400000000000000000')"
    def roundedPointPolygon = "ST_GeogFromWKB('010300000001000000040000000000000000004d4000000000000000000000000000804c40000000000000f0bf0000000000004d40000000000000f0bf0000000000004d400000000000000000')"
    def roundedExteriorPoint = "ST_GeogFromWKB('01010000000100000000004d400000000000000000')"
    [
        ["ST_Contains", roundedInteriorPolygon, roundedInteriorLine],
        ["ST_Within", roundedInteriorLine, roundedInteriorPolygon],
        ["ST_Touches", roundedInteriorLine, roundedInteriorPolygon],
        ["ST_Touches", roundedInteriorPolygon, roundedInteriorLine],
        ["ST_Touches", roundedInteriorPolygon, roundedOtherPolygon],
        ["ST_Touches", roundedOtherPolygon, roundedInteriorPolygon],
        ["ST_Overlaps", roundedInteriorPolygon, roundedOtherPolygon],
        ["ST_Overlaps", roundedOtherPolygon, roundedInteriorPolygon],
        ["ST_Contains", roundedPointPolygon, roundedExteriorPoint],
        ["ST_Within", roundedExteriorPoint, roundedPointPolygon],
        ["ST_Intersects", roundedExteriorPoint, roundedPointPolygon],
        ["ST_Intersects", roundedPointPolygon, roundedExteriorPoint],
        ["ST_Disjoint", roundedExteriorPoint, roundedPointPolygon],
        ["ST_Disjoint", roundedPointPolygon, roundedExteriorPoint]
    ].each { relation ->
        test {
            sql "select ${relation[0]}(${relation[1]},${relation[2]})"
            exception "ambiguous spherical Polygon boundary"
        }
    }
    order_qt_geography_boundary_interior_controls """select
        ST_Touches(ST_GeogFromWKB('0102000000020000000000000000004d4000000000000000000000000000004d40000000000000f03f'), ${roundedInteriorPolygon}),
        ST_Contains(${roundedInteriorPolygon}, ST_GeogFromWKB('0102000000020000000000000000004d4000000000000000000000000000004d40000000000000f03f')),
        ST_Contains(${roundedPointPolygon}, ST_GeogFromWKB('01010000003333333333f34c40000000000000e0bf')),
        ST_Intersects(${roundedPointPolygon}, ST_GeogFromWKB('01010000000000000000004d400000000000000000')),
        ST_Touches(${roundedPointPolygon}, ${roundedExteriorPoint}),
        ST_Touches(${roundedPartialLine}, ${roundedInteriorPolygon})"""
    // A genuine endpoint contact does not erase a separate raw interior crossing.
    order_qt_geography_raw_line_interior_crossing """select
        ST_Touches(ST_GeogFromWKB('01020000000200000000000000000000000000000000004d4000000000000000000000000000804d40'), ST_GeogFromWKB('01020000000400000000000000000000000000000000804d40000000000000f0bf0000000000404d4000000000000000000100000000004d40000000000000f03f0000000000404d40')), ST_Touches(ST_GeogFromWKB('01020000000400000000000000000000000000000000804d40000000000000f0bf0000000000404d4000000000000000000100000000004d40000000000000f03f0000000000404d40'), ST_GeogFromWKB('01020000000200000000000000000000000000000000004d4000000000000000000000000000804d40')),
        ST_Touches(ST_GeogFromWKB('01020000000200000000000000000000000000000000004d4000000000000000000000000000804d40'), ST_GeogFromWKB('01020000000200000000000000000000000000000000804d40000000000000f03f0000000000804d40')), ST_Touches(ST_GeogFromWKB('01020000000200000000000000000000000000000000804d40000000000000f03f0000000000804d40'), ST_GeogFromWKB('01020000000200000000000000000000000000000000004d4000000000000000000000000000804d40'))"""
    def roundedVertexPolygon = "ST_GeogFromWKB('010300000001000000040000000000000000004d400000000000004d400000000000804d400000000000004d400000000000004d400000000000804d400000000000004d400000000000004d40')"
    def roundedVertexOther = "ST_GeogFromWKB('010300000001000000040000000100000000004d400100000000004d400000000000804c400000000000804c400000000000804d400000000000804c400100000000004d400100000000004d40')"
    for (boolean reverse : [false, true]) {
        test {
            sql "select ST_Overlaps(${reverse ? roundedVertexOther : roundedVertexPolygon}, ${reverse ? roundedVertexPolygon : roundedVertexOther})"
            exception "ambiguous spherical Polygon boundary interiors"
        }
    }
    order_qt_geography_polygon_vertex_overlap_controls """select
        ST_Overlaps(ST_GeogFromWKB('010300000001000000040000000000000000004d400000000000004d400000000000804d400000000000004d400000000000004d400000000000804d400000000000004d400000000000004d40'), ST_GeogFromWKB('010300000001000000040000000000000000004d400000000000004d400000000000804c400000000000804c400000000000804d400000000000804c400000000000004d400000000000004d40')), ST_Overlaps(ST_GeogFromWKB('010300000001000000040000000000000000004d400000000000004d400000000000804c400000000000804c400000000000804d400000000000804c400000000000004d400000000000004d40'), ST_GeogFromWKB('010300000001000000040000000000000000004d400000000000004d400000000000804d400000000000004d400000000000004d400000000000804d400000000000004d400000000000004d40')),
        ST_Overlaps(ST_GeogFromWKB('010300000001000000040000000000000000004d400000000000004d400000000000804d400000000000004d400000000000004d400000000000804d400000000000004d400000000000004d40'), ST_GeogFromWKB('01030000000100000004000000cdcccccccc0c4d40cdcccccccc0c4d400000000000804c400000000000804c400000000000804d400000000000804c40cdcccccccc0c4d40cdcccccccc0c4d40')), ST_Overlaps(ST_GeogFromWKB('01030000000100000004000000cdcccccccc0c4d40cdcccccccc0c4d400000000000804c400000000000804c400000000000804d400000000000804c40cdcccccccc0c4d40cdcccccccc0c4d40'), ST_GeogFromWKB('010300000001000000040000000000000000004d400000000000004d400000000000804d400000000000004d400000000000004d400000000000804d400000000000004d400000000000004d40'))"""


    // Adjacent raw rectangles share the meridian, including a 58+ulp subdivision.
    def adjacentPolygon = "ST_GeogFromWKB('0103000000010000000500000000000000000000000000000000004d40000000000000f03f0000000000004d40000000000000f03f0000000000804d4000000000000000000000000000804d4000000000000000000000000000004d40')"
    def adjacentNeighbours = [
        '0103000000010000000600000000000000000000000000000000004d4000000000000000000100000000004d4000000000000000000000000000804d40000000000000f0bf0000000000804d40000000000000f0bf0000000000004d4000000000000000000000000000004d40',
        '0103000000010000000600000000000000000000000000000000804d40000000000000f0bf0000000000804d40000000000000f0bf0000000000004d4000000000000000000000000000004d4000000000000000000100000000004d4000000000000000000000000000804d40',
        '0103000000010000000600000000000000000000000000000000004d40000000000000f0bf0000000000004d40000000000000f0bf0000000000804d4000000000000000000000000000804d4000000000000000000100000000004d4000000000000000000000000000004d40'
    ]
    def adjacentRows = adjacentNeighbours.withIndex().collect { wkb, id ->
        "select ${id} id, ${adjacentPolygon} a, ST_GeogFromWKB('${wkb}') b"
    }.join(" union all ")
    order_qt_geography_adjacent_polygon_subdivision """select id,
        ST_Overlaps(a,b), ST_Overlaps(b,a), ST_Touches(a,b), ST_Touches(b,a),
        ST_Intersects(a,b), ST_Disjoint(a,b) from (${adjacentRows}) shapes order by id"""

    // Rounded strict coverage must not hide an exterior raw apex at 58+ulp.
    def strictPolygon = "ST_GeogFromWKB('010300000001000000040000000000000000004d4000000000000000000000000000804c40000000000000f0bf0000000000004d40000000000000f0bf0000000000004d400000000000000000')"
    def exteriorApexPolygon = "ST_GeogFromWKB('010300000001000000040000000100000000004d4000000000000000000000000000e04c40000000000000e0bf3333333333f34c40000000000000e0bf0100000000004d400000000000000000')"
    for (String function : ["ST_Contains", "ST_Within", "ST_Overlaps"]) {
        for (boolean reverse : [false, true]) {
            test {
                sql "select ${function}(${reverse ? exteriorApexPolygon : strictPolygon}, ${reverse ? strictPolygon : exteriorApexPolygon})"
                exception "ambiguous spherical Polygon boundary interiors"
            }
        }
    }
    def exactApexPolygon = "ST_GeogFromWKB('010300000001000000040000000000000000004d4000000000000000000000000000e04c40000000000000e0bf3333333333f34c40000000000000e0bf0000000000004d400000000000000000')"
    order_qt_geography_strict_polygon_coverage_controls """select
        ST_Contains(${strictPolygon}, ${exactApexPolygon}),
        ST_Within(${exactApexPolygon}, ${strictPolygon}),
        ST_Overlaps(${strictPolygon}, ${exactApexPolygon}),
        ST_Overlaps(${exactApexPolygon}, ${strictPolygon})"""

    // A raw exterior line endpoint must not become the polygon apex after S2 rounding.
    for (String wkb : [
            '0102000000020000000100000000004d4000000000000000000000000000e04c40000000000000e0bf',
            '0102000000020000000000000000e04c40000000000000e0bf0100000000004d400000000000000000']) {
        def line = "ST_GeogFromWKB('${wkb}')"
        test {
            sql "select ST_Contains(${strictPolygon}, ${line})"
            exception "ambiguous spherical Polygon boundary interiors"
        }
        test {
            sql "select ST_Within(${line}, ${strictPolygon})"
            exception "ambiguous spherical Polygon boundary interiors"
        }
    }
    def exactApexLine = "ST_GeogFromWKB('0102000000020000000000000000004d4000000000000000000000000000e04c40000000000000e0bf')"
    order_qt_geography_polygon_line_coverage_controls """select
        ST_Contains(${strictPolygon}, ${exactApexLine}), ST_Within(${exactApexLine}, ${strictPolygon}),
        ST_Contains(${exactApexLine}, ${strictPolygon}), ST_Within(${strictPolygon}, ${exactApexLine})"""

    // Exactly antipodal raw endpoints have no unique spherical edge; storage is still valid.
    test {
        sql "select ST_Length(ST_GeogFromWKB('0102000000020000000000000000000000000000000000000000000000008066400000000000000000'))"
        exception "does not support this Geography WKB shape"
    }
}
