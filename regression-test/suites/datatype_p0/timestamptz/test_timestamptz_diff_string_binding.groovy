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

suite("test_timestamptz_diff_string_binding") {
    // Which overload a *_diff call binds on string input (apache/doris#66120). The session zones
    // below are chosen so that the instant (TIMESTAMPTZ) and civil (DATETIMEV2) differences
    // disagree, so each result pins the binding.
    sql "set time_zone = 'America/Los_Angeles'"

    // Literals with an explicit zone bind TIMESTAMPTZ whether the offset is written -0700 or
    // -07:00: 2021-03-15 07:00:00 UTC minus 2021-03-14 08:00:00 UTC is 23 elapsed hours, not
    // the 24 civil hours between the wall-clock values.
    qt_zoned_compact_and_colon "select hours_diff('2021-03-15 00:00:00-0700', '2021-03-14 00:00:00-08:00')"
    qt_zoned_colon_and_compact "select hours_diff('2021-03-14 00:00:00-08:00', '2021-03-15 00:00:00-0700')"
    qt_zoned_colon "select hours_diff('2021-03-15 00:00:00-07:00', '2021-03-14 00:00:00-08:00')"
    qt_zoned_typed """
        select hours_diff(cast('2021-03-15 00:00:00-0700' as timestamptz(6)),
                          cast('2021-03-14 00:00:00-08:00' as timestamptz(6)))
    """

    // A zoned literal beside a zone-less one keeps TIMESTAMPTZ: 2021-03-14 01:30:00 PST is
    // 09:30:00 UTC, one elapsed hour before 03:30:00-07:00, although the wall clock moved two
    // hours across the spring-forward gap.
    qt_zoned_and_zoneless "select hours_diff('2021-03-14 03:30:00-07:00', '2021-03-14 01:30:00')"
    qt_zoneless_and_zoned "select hours_diff('2021-03-14 01:30:00', '2021-03-14 03:30:00-07:00')"

    // Zone-less literals bind DATETIMEV2: the two civil hours.
    qt_zoneless "select hours_diff('2021-03-14 03:30:00', '2021-03-14 01:30:00')"

    // String-typed slots carry no zone to inspect and bind DATETIMEV2 as well, so the same
    // values give the same civil result from a VARCHAR column ...
    sql "drop table if exists tz_diff_string_binding"
    sql """
        create table tz_diff_string_binding (id int, a varchar(32) null, b varchar(32) null)
        duplicate key(id) distributed by hash(id) buckets 1
        properties('replication_num' = '1')
    """
    sql """
        insert into tz_diff_string_binding values
        (1, '2021-03-14 03:30:00', '2021-03-14 01:30:00'),
        (2, '2025-08-01 00:00:00', '2025-05-30 11:40:09'),
        (3, '2025-08-02 00:00:00', '2024-09-30 19:40:02')
    """
    qt_stored_civil_hours "select id, hours_diff(a, b) from tz_diff_string_binding where id = 1"

    // ... and the day counts of the issue's reproducer, which bound TIMESTAMPTZ before and
    // came out one day short under a positive offset.
    sql "set time_zone = '+08:00'"
    qt_stored_issue_days "select id, datediff(a, b) from tz_diff_string_binding where id in (2, 3) order by id"
    qt_subquery_issue_days """
        select datediff(a, b)
        from (select '2025-08-01 00:00:00' as a, '2025-05-30 11:40:09' as b) t
    """
    qt_union_issue_days """
        select datediff(a, b)
        from (select '2025-08-01 00:00:00' as a, '2025-05-30 11:40:09' as b
              union all select '2025-08-02 00:00:00', '2024-09-30 19:40:02') t
        order by 1
    """

    // A VARCHAR column can hold zoned and zone-less rows together, so no overload suits every
    // row. The slot binds DATETIMEV2 but is converted through TIMESTAMPTZ first: that parser
    // takes offsets the DATETIME one rejects, such as -14:21, and those rows gave NULL, or
    // failed the query under enable_strict_cast, while the slot was cast straight to
    // DATETIMEV2. The instant is then read back in the session zone, so a zone-less row keeps
    // its wall-clock time.
    //
    // Rows 9 to 11 are valid UTC instants whose session-local time is outside the DATETIMEV2
    // years: 9999-12-31 23:00:00+00:00 is 10000-01-01 07:00:00 at +08:00, and
    // 0000-01-01 01:00:00+00:00 is in year -1 at -08:00. They have no wall-clock value, so the
    // call falls back to the TIMESTAMPTZ result they had before the slot moved to DATETIMEV2,
    // in either cast mode. Row 10 pairs such an instant with a zone-less value, which falls
    // back with it and is read as an instant: 24 hours.
    sql """
        insert into tz_diff_string_binding values
        (4, '1800-01-01 01:00:00-14:21', '1800-01-01 00:00:00-14:21'),
        (5, '1800-01-01 01:00:00-13:21', '1800-01-01 00:00:00-13:21'),
        (6, '2025-08-01 01:00:00+08:00', '2025-08-01 00:00:00+08:00'),
        (7, '2025-08-01 01:00:00', '2025-08-01 00:00:00'),
        (8, '2025-08-01 01:30:00+09:00', '2025-08-01 00:00:00'),
        (9, '9999-12-31 23:00:00+00:00', '9999-12-31 22:00:00+00:00'),
        (10, '9999-12-31 23:00:00+00:00', '9999-12-31 07:00:00'),
        (11, '0000-01-01 01:00:00+00:00', '0000-01-01 00:00:00+00:00'),
        (12, null, '2025-08-01 00:00:00')
    """
    for (def strict : [false, true]) {
        def mode = strict ? "strict" : "non_strict"
        sql "set enable_strict_cast = ${strict}"
        sql "set time_zone = '+08:00'"
        "qt_stored_offsets_${mode}"("""
            select id, hours_diff(a, b) from tz_diff_string_binding where id between 4 and 7 order by id
        """)
        // An offset is applied, not dropped: 01:30:00+09:00 is 00:30:00 in the +08:00 session,
        // half an hour after the zone-less 00:00:00 beside it.
        "qt_stored_offset_applied_${mode}"("""
            select id, minutes_diff(a, b) from tz_diff_string_binding where id = 8
        """)
        // Zone-less rows still count civil days (#66120).
        "qt_stored_issue_days_${mode}"("""
            select id, datediff(a, b) from tz_diff_string_binding where id in (2, 3) order by id
        """)
        "qt_stored_upper_boundary_${mode}"("""
            select id, hours_diff(a, b) from tz_diff_string_binding where id in (9, 10) order by id
        """)
        "qt_stored_null_${mode}"("""
            select id, hours_diff(a, b) from tz_diff_string_binding where id = 12
        """)
        sql "set time_zone = '-08:00'"
        "qt_stored_lower_boundary_${mode}"("""
            select id, hours_diff(a, b) from tz_diff_string_binding where id = 11
        """)
    }
}
