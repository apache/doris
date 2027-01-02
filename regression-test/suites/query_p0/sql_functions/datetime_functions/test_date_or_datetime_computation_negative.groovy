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

suite("test_date_or_datetime_computation_negative") {
    sql """ DROP TABLE IF EXISTS test_date_or_datetime_computation_negative """
    sql """ CREATE TABLE IF NOT EXISTS test_date_or_datetime_computation_negative (
                `row_id` LARGEINT NOT NULL,
                `date` DATE NOT NULL,
                `date_null` DATE NULL,
                `dateV2` DATEV2 NOT NULL,
                `dateV2_null` DATEV2 NULL,
                `datetime` DATETIME NOT NULL,
                `datetime_null` DATETIME NULL )
            DUPLICATE KEY(`row_id`)
            DISTRIBUTED BY HASH(`row_id`) BUCKETS 1
            PROPERTIES (
                "replication_allocation" = "tag.location.default: 1"
            );"""

    sql "set enable_insert_strict = false;"
    sql "set parallel_pipeline_task_num = 3;"

    sql """INSERT INTO test_date_or_datetime_computation_negative VALUES (1, '0000-01-01', '0000-01-01', '0000-01-01', '0000-01-01', '0000-01-01 00:00:00', '0000-01-01 00:00:00');"""
    sql """INSERT INTO test_date_or_datetime_computation_negative VALUES (2, '0000-01-01', NULL, '0000-01-01', NULL, '0000-01-01 00:00:00', NULL);"""
    sql """INSERT INTO test_date_or_datetime_computation_negative VALUES (3, '9999-12-31', '9999-12-31', '9999-12-31', '9999-12-31', '9999-12-31 23:59:59', '9999-12-31 23:59:59');"""
    sql """INSERT INTO test_date_or_datetime_computation_negative VALUES (4, '9999-12-31', NULL, '9999-12-31', NULL, '9999-12-31 23:59:59', NULL);"""

    test {
        sql """SELECT date_sub(date, interval 1 year) FROM test_date_or_datetime_computation_negative WHERE row_id=1;"""
        check {result, exception, startTime, endTime ->
                assertTrue (exception != null)}

        sql """SELECT date_sub(dateV2, interval 1 year) FROM test_date_or_datetime_computation_negative WHERE row_id=1;"""
        check {result, exception, startTime, endTime ->
                assertTrue (exception != null)}

        sql """SELECT date_sub(datetime, interval 1 year) FROM test_date_or_datetime_computation_negative WHERE row_id=1;"""
        check {result, exception, startTime, endTime ->
                assertTrue (exception != null)}

        sql """SELECT date_sub(date_null, interval 1 year), date_sub(dateV2_null, interval 1 year), date_sub(datetime_null, interval 1 year) FROM test_date_or_datetime_computation_negative ORDER BY row_id;"""
        check {result, exception, startTime, endTime ->
                assertTrue (exception != null)}
    }

    test {
        sql """SELECT date_sub(date, interval 1 month) FROM test_date_or_datetime_computation_negative WHERE row_id=1;"""
        check {result, exception, startTime, endTime ->
                assertTrue (exception != null)}

        sql """SELECT date_sub(dateV2, interval 1 month) FROM test_date_or_datetime_computation_negative WHERE row_id=1;"""
        check {result, exception, startTime, endTime ->
                assertTrue (exception != null)}

        sql """SELECT date_sub(datetime, interval 1 month) FROM test_date_or_datetime_computation_negative WHERE row_id=1;"""
        check {result, exception, startTime, endTime ->
                assertTrue (exception != null)}

        sql """SELECT date_sub(date_null, interval 1 month), date_sub(dateV2_null, interval 1 month), date_sub(datetime_null, interval 1 month) FROM test_date_or_datetime_computation_negative ORDER BY row_id;"""
        check {result, exception, startTime, endTime ->
                assertTrue (exception != null)}
    }

    test {
        sql """ SELECT date_sub(date, interval 1 week) FROM test_date_or_datetime_computation_negative WHERE row_id=1;"""
        check {result, exception, startTime, endTime ->
                assertTrue (exception != null)}

        sql """ SELECT date_sub(dateV2, interval 1 week) FROM test_date_or_datetime_computation_negative WHERE row_id=1;"""
        check {result, exception, startTime, endTime ->
                assertTrue (exception != null)}

        sql """ SELECT date_sub(datetime, interval 1 week) FROM test_date_or_datetime_computation_negative WHERE row_id=1; """
        check {result, exception, startTime, endTime ->
                assertTrue (exception != null)}
    
        sql """SELECT date_sub(date_null, interval 1 week), date_sub(dateV2_null, interval 1 week), date_sub(datetime_null, interval 1 week) FROM test_date_or_datetime_computation_negative ORDER BY row_id;"""
        check {result, exception, startTime, endTime ->
                assertTrue (exception != null)}
    }

    test {
        sql """SELECT date_sub(date, interval 1 day) FROM test_date_or_datetime_computation_negative WHERE row_id=1;"""
        check {result, exception, startTime, endTime ->
                assertTrue (exception != null)}

        sql """SELECT date_sub(dateV2, interval 1 day) FROM test_date_or_datetime_computation_negative WHERE row_id=1;"""
        check {result, exception, startTime, endTime ->
                assertTrue (exception != null)}

        sql """SELECT date_sub(datetime, interval 1 day) FROM test_date_or_datetime_computation_negative WHERE row_id=1;"""
        check {result, exception, startTime, endTime ->
                assertTrue (exception != null)}
    
        sql """SELECT date_sub(date_null, interval 1 day), date_sub(dateV2_null, interval 1 day), date_sub(datetime_null, interval 1 day) FROM test_date_or_datetime_computation_negative ORDER BY row_id;"""
        check {result, exception, startTime, endTime ->
                assertTrue (exception != null)}
    }

    test {
        sql """SELECT date_sub(date, interval 1 hour) FROM test_date_or_datetime_computation_negative WHERE row_id=1;"""
        check {result, exception, startTime, endTime ->
                assertTrue (exception != null)}

        sql """SELECT date_sub(dateV2, interval 1 hour) FROM test_date_or_datetime_computation_negative WHERE row_id=1;"""
        check {result, exception, startTime, endTime ->
                assertTrue (exception != null)}

        sql """SELECT date_sub(datetime, interval 1 hour) FROM test_date_or_datetime_computation_negative WHERE row_id=1;"""
        check {result, exception, startTime, endTime ->
                assertTrue (exception != null)}
    
        sql """ SELECT date_sub(date_null, interval 1 hour), date_sub(dateV2_null, interval 1 hour), date_sub(datetime_null, interval 1 hour) FROM test_date_or_datetime_computation_negative ORDER BY row_id;"""
        check {result, exception, startTime, endTime ->
                assertTrue (exception != null)}
    }

    test {
        sql """SELECT date_sub(date, interval 1 minute) FROM test_date_or_datetime_computation_negative WHERE row_id=1;"""
        check {result, exception, startTime, endTime ->
                assertTrue (exception != null)}

        sql """SELECT date_sub(dateV2, interval 1 minute) FROM test_date_or_datetime_computation_negative WHERE row_id=1;"""
        check {result, exception, startTime, endTime ->
                assertTrue (exception != null)}

        sql """SELECT date_sub(datetime, interval 1 minute) FROM test_date_or_datetime_computation_negative WHERE row_id=1;"""
        check {result, exception, startTime, endTime ->
                assertTrue (exception != null)}
    
        sql """SELECT date_sub(date_null, interval 1 minute), date_sub(dateV2_null, interval 1 minute), date_sub(datetime_null, interval 1 minute) FROM test_date_or_datetime_computation_negative ORDER BY row_id;"""
        check {result, exception, startTime, endTime ->
                assertTrue (exception != null)}
    }

    test {
        sql """SELECT date_sub(date, interval 1 second) FROM test_date_or_datetime_computation_negative WHERE row_id=1;"""
        check {result, exception, startTime, endTime ->
                assertTrue (exception != null)}

        sql """SELECT date_sub(dateV2, interval 1 second) FROM test_date_or_datetime_computation_negative WHERE row_id=1;"""
        check {result, exception, startTime, endTime ->
                assertTrue (exception != null)}

        sql """SELECT date_sub(datetime, interval 1 second) FROM test_date_or_datetime_computation_negative WHERE row_id=1;"""
        check {result, exception, startTime, endTime ->
                assertTrue (exception != null)}
    
        sql """SELECT date_sub(date_null, interval 1 second), date_sub(dateV2_null, interval 1 second), date_sub(datetime_null, interval 1 second) FROM test_date_or_datetime_computation_negative ORDER BY row_id;"""
        check {result, exception, startTime, endTime ->
                assertTrue (exception != null)}
    }


    test {
        sql """SELECT date_add(date, interval 1 year) FROM test_date_or_datetime_computation_negative WHERE row_id=3;"""
        check {result, exception, startTime, endTime ->
                assertTrue (exception != null)}

        sql """SELECT date_add(dateV2, interval 1 year) FROM test_date_or_datetime_computation_negative WHERE row_id=3;"""
        check {result, exception, startTime, endTime ->
                assertTrue (exception != null)}

        sql """SELECT date_add(datetime, interval 1 year) FROM test_date_or_datetime_computation_negative WHERE row_id=3;"""
        check {result, exception, startTime, endTime ->
                assertTrue (exception != null)}
    
        sql """SELECT date_add(date_null, interval 1 year), date_add(dateV2_null, interval 1 year), date_add(datetime_null, interval 1 year) FROM test_date_or_datetime_computation_negative ORDER BY row_id;"""
        check {result, exception, startTime, endTime ->
                assertTrue (exception != null)}
    }

    test {
        sql """SELECT date_add(date, interval 1 month) FROM test_date_or_datetime_computation_negative WHERE row_id=3;"""
        check {result, exception, startTime, endTime ->
                assertTrue (exception != null)}

        sql """SELECT date_add(dateV2, interval 1 month) FROM test_date_or_datetime_computation_negative WHERE row_id=3;"""
        check {result, exception, startTime, endTime ->
                assertTrue (exception != null)}

        sql """SELECT date_add(datetime, interval 1 month) FROM test_date_or_datetime_computation_negative WHERE row_id=3;"""
        check {result, exception, startTime, endTime ->
                assertTrue (exception != null)}
    
        sql """SELECT date_add(date_null, interval 1 month), date_add(dateV2_null, interval 1 month), date_add(datetime_null, interval 1 month) FROM test_date_or_datetime_computation_negative ORDER BY row_id;"""
        check {result, exception, startTime, endTime ->
                assertTrue (exception != null)}
    }

    test {
        sql """ SELECT date_add(date, interval 1 week) FROM test_date_or_datetime_computation_negative WHERE row_id=3;"""
        check {result, exception, startTime, endTime ->
                assertTrue (exception != null)}

        sql """ SELECT date_add(dateV2, interval 1 week) FROM test_date_or_datetime_computation_negative WHERE row_id=3;"""
        check {result, exception, startTime, endTime ->
                assertTrue (exception != null)}

        sql """ SELECT date_add(datetime, interval 1 week) FROM test_date_or_datetime_computation_negative WHERE row_id=3; """
        check {result, exception, startTime, endTime ->
                assertTrue (exception != null)}
    
        sql """SELECT date_add(date_null, interval 1 week), date_add(dateV2_null, interval 1 week), date_add(datetime_null, interval 1 week) FROM test_date_or_datetime_computation_negative ORDER BY row_id;"""
        check {result, exception, startTime, endTime ->
                assertTrue (exception != null)}
    }

    test {
        sql """SELECT date_add(date, interval 1 day) FROM test_date_or_datetime_computation_negative WHERE row_id=3;"""
        check {result, exception, startTime, endTime ->
                assertTrue (exception != null)}

        sql """SELECT date_add(dateV2, interval 1 day) FROM test_date_or_datetime_computation_negative WHERE row_id=3;"""
        check {result, exception, startTime, endTime ->
                assertTrue (exception != null)}

        sql """SELECT date_add(datetime, interval 1 day) FROM test_date_or_datetime_computation_negative WHERE row_id=3;"""
        check {result, exception, startTime, endTime ->
                assertTrue (exception != null)}
    
        sql """SELECT date_add(date_null, interval 1 day), date_add(dateV2_null, interval 1 day), date_add(datetime_null, interval 1 day) FROM test_date_or_datetime_computation_negative ORDER BY row_id;"""
        check {result, exception, startTime, endTime ->
                assertTrue (exception != null)}
    }

    test {
        sql """SELECT date_add(date, interval 1 hour) FROM test_date_or_datetime_computation_negative WHERE row_id=3;"""
        check {result, exception, startTime, endTime ->
                assertTrue (exception != null)}

        sql """SELECT date_add(dateV2, interval 1 hour) FROM test_date_or_datetime_computation_negative WHERE row_id=3;"""
        check {result, exception, startTime, endTime ->
                assertTrue (exception != null)}

        sql """SELECT date_add(datetime, interval 1 hour) FROM test_date_or_datetime_computation_negative WHERE row_id=3;"""
        check {result, exception, startTime, endTime ->
                assertTrue (exception != null)}
    
        sql """ SELECT date_add(date_null, interval 1 hour), date_add(dateV2_null, interval 1 hour), date_add(datetime_null, interval 1 hour) FROM test_date_or_datetime_computation_negative ORDER BY row_id;"""
        check {result, exception, startTime, endTime ->
                assertTrue (exception != null)}
    }

    test {
        sql """SELECT date_add(date, interval 1 minute) FROM test_date_or_datetime_computation_negative WHERE row_id=3;"""
        check {result, exception, startTime, endTime ->
                assertTrue (exception != null)}

        sql """SELECT date_add(dateV2, interval 1 minute) FROM test_date_or_datetime_computation_negative WHERE row_id=3;"""
        check {result, exception, startTime, endTime ->
                assertTrue (exception != null)}

        sql """SELECT date_add(datetime, interval 1 minute) FROM test_date_or_datetime_computation_negative WHERE row_id=3;"""
        check {result, exception, startTime, endTime ->
                assertTrue (exception != null)}
    
        sql """SELECT date_add(date_null, interval 1 minute), date_add(dateV2_null, interval 1 minute), date_add(datetime_null, interval 1 minute) FROM test_date_or_datetime_computation_negative ORDER BY row_id;"""
        check {result, exception, startTime, endTime ->
                assertTrue (exception != null)}
    }

    test {
        sql """SELECT date_add(date, interval 1 second) FROM test_date_or_datetime_computation_negative WHERE row_id=3;"""
        check {result, exception, startTime, endTime ->
                assertTrue (exception != null)}

        sql """SELECT date_add(dateV2, interval 1 second) FROM test_date_or_datetime_computation_negative WHERE row_id=3;"""
        check {result, exception, startTime, endTime ->
                assertTrue (exception != null)}

        sql """SELECT date_add(datetime, interval 1 second) FROM test_date_or_datetime_computation_negative WHERE row_id=3;"""
        check {result, exception, startTime, endTime ->
                assertTrue (exception != null)}
    
        sql """SELECT date_add(date_null, interval 1 second), date_add(dateV2_null, interval 1 second), date_add(datetime_null, interval 1 second) FROM test_date_or_datetime_computation_negative ORDER BY row_id;"""
        check {result, exception, startTime, endTime ->
                assertTrue (exception != null)}
    }

    // These BIGINT offsets used to wrap to five minutes or 44 seconds in the BE.
    test {
        sql "SELECT minutes_add('2020-02-02', 4611686018427387909)"
        exception "out of range"
    }
    test {
        sql "SELECT timestampadd(MINUTE, 307445734561825861, '2020-02-02')"
        exception "out of range"
    }
    test {
        sql """SELECT minutes_sub(datetime, CAST(row_id - 4611686018427387910 AS BIGINT))
               FROM test_date_or_datetime_computation_negative WHERE row_id = 1"""
        exception "out of range"
    }
    test {
        sql """SELECT date_sub(datetime, INTERVAL 4611686018427387909 MINUTE)
               FROM test_date_or_datetime_computation_negative WHERE row_id = 3"""
        exception "out of range"
    }

    // TODO:
    // nagetive test for microseconds_add/milliseconds_add/seconds_add/minutes_add/hours_add/days_add/weeks_add/months_add/years_add

    test {
        sql """SELECT hours_add(date, 24) FROM test_date_or_datetime_computation_negative WHERE row_id = 3;"""
        check {result, exception, startTime, endTime ->
                assertTrue (exception != null)}

        sql """SELECT hours_add(dateV2, 24) FROM test_date_or_datetime_computation_negative WHERE row_id = 3;"""
        check {result, exception, startTime, endTime ->
                assertTrue (exception != null)}

        sql """SELECT hours_add(datetime, 24) FROM test_date_or_datetime_computation_negative WHERE row_id = 3;"""
        check {result, exception, startTime, endTime ->
                assertTrue (exception != null)}
    
        sql """SELECT hours_add(date_null, 24), hours_add(dateV2_null, 24), hours_add(datetime_null, 24) FROM test_date_or_datetime_computation_negative ORDER BY row_id;"""
        check {result, exception, startTime, endTime ->
                assertTrue (exception != null)}
    }

    // These BIGINT offsets used to wrap to one second in the BE.
    test {
        sql """SELECT milliseconds_add(datetime, CAST(row_id + 2305843009213694951 AS BIGINT))
               FROM test_date_or_datetime_computation_negative WHERE row_id = 1"""
        exception "out of range"
    }
    test {
        sql """SELECT milliseconds_sub(datetime, CAST(row_id + 2305843009213694949 AS BIGINT))
               FROM test_date_or_datetime_computation_negative WHERE row_id = 3"""
        exception "out of range"
    }

    // Exercise the BE with a nonconstant datetime and minimum signed intervals.
    def checkMinimum = { units, type, minimum ->
        units.each { unit ->
            ["add", "sub"].each { op ->
                test {
                    sql """SELECT ${unit}_${op}(SECONDS_ADD('2020-02-02 00:00:00', number),
                             CAST('${minimum}' AS ${type})) FROM numbers("number" = "1")"""
                    exception "Operation ${unit}_${op} of 2020-02-02 00:00:00, ${minimum} out of range"
                }
            }
        }
    }
    checkMinimum(["years", "months", "hours", "days", "weeks"], "INT", "-2147483648")
    checkMinimum(["seconds", "microseconds", "milliseconds", "minutes"], "BIGINT", "-9223372036854775808")

    // The same INT minimum is a valid BIGINT offset in seconds.
    test {
        sql """SELECT CAST(SECONDS_ADD(SECONDS_ADD('2020-02-02 00:00:00', number),
                       CAST('-2147483648' AS BIGINT)) AS STRING) FROM numbers("number" = "1")
               ORDER BY number"""
        result([["1952-01-14 20:45:52"]])
    }
}
