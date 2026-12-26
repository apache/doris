<!--
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

  http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing,
software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
KIND, either express or implied.  See the License for the
specific language governing permissions and limitations
under the License.
-->

# Guide for test cases

## External P2 data preparation

For a new external account or cluster, start with the
[dataset preparation and migration guide](script/external_table_p2/README.md).
It links initialization scripts, per-service configuration and acceptance checks.

## General Case

1. Write "def" before variable names; otherwise, they will be global variables and may be affected by other cases running in parallel.

    Problematic code:
    ```
    ret = ***
    ```

    Correct code:
    ```
    def ret = ***
    ```

2. Avoid setting global session variables or modifying cluster configurations in cases, as it may affect other cases.

    Problematic code:
    ```
    sql """set global enable_pipeline_x_engine=true;"""
    ```

    Correct code:
    ```
    sql """set enable_pipeline_x_engine=true;"""
    ```

3. If it is necessary to set global variables or modify cluster configurations, specify the case to run in a nonConcurrent manner.

    [Example](https://github.com/apache/doris/blob/master/regression-test/suites/query_p0/sql_functions/cast_function/test_cast_string_to_array.groovy#L18)

4. For cases involving time-related operations, it is best to use fixed time values instead of dynamic values like the `now()` function to prevent cases from failing after some time.

    Problematic code:
    ```
    sql """select count(*) from table where created < now();"""
    ```

    Correct code:
    ```
    sql """select count(*) from table where created < '2023-11-13';"""
    ```

5. After streamloading in a case, add a sync to ensure stability when executing in a multi-FE environment.

    Problematic code:
    ```
    streamLoad { ... }
    sql """select count(*) from table """
    ```

    Correct code:
    ```
    streamLoad { ... }
    sql """sync"""
    sql """select count(*) from table """
    ```

6. For UDF cases, make sure to copy the corresponding JAR file to all BE machines.

    [Example](https://github.com/apache/doris/blob/master/regression-test/suites/javaudf_p0/test_javaudf_case.groovy#L27) 

7. Do not create the same table in different cases under the same directory to avoid conflicts.

8. Cases injected should be marked as nonConcurrent and ensured injection to be removed after running the case.

9. Docker case run in a docker cluster. The docker cluster is new created and independent, not contains history data, not affect other cluster.

   Docker case can add/drop/start/stop/restart fe and be, and specify fe and be num.

   Example will see [demo_p0/docker_action.groovy](https://github.com/apache/doris/blob/master/regression-test/suites/demo_p0/docker_action.groovy)

   Read the annotation carefully in the example file.

   Also read the [doris-compose](https://github.com/apache/doris/tree/master/docker/runtime/doris-compose) readme.

10. Do not use raw `Thread.start` or `Thread.startDaemon` to run SQL in a case. Use the framework `thread` or `extraThread` helper and call `future.get()` to wait for completion, so exceptions are reported to the case that created the thread.

    Problematic code:
    ```
    def t = Thread.start {
        sql """insert into tbl values (1)"""
    }
    t.join()
    ```

    Correct code:
    ```
    def future = thread("insert-thread") {
        sql """insert into tbl values (1)"""
    }
    future.get()
    ```

## FE and BE operations HTTP calls

Prefer the existing helpers in `plugins/plugin_compaction.groovy` and `plugins/plugin_curl_requester.groovy`,
such as `be_show_tablet_status`, `show_be_config` and `update_be_config`. For other operations, use
`opsGet(url)` or `opsPost(url, body)` instead of launching curl. Both return `[exitCode, stdout, stderr]`.
Use `Http.opsGet(url, true)` for parsed JSON, or `opsUri` instead of `uri` inside `httpTest`.

Operations clients share `Http.opsRequest`. Set `opsHttpToken` in the regression config to match
`http_token` on the test FEs and BEs (the CI and Docker fixture is `ops-test`). With a token, helpers
omit Basic credentials. An empty `opsHttpToken` keeps the previous request credentials for legacy clusters.
Use ordinary HTTP helpers for data APIs, Meta Service, external URLs and explicit authentication checks.

## Compatibility case

Refers to the resources or rules created on the initial cluster during FE testing or upgrade testing, which can still be used normally after the cluster restart or upgrade, such as permissions, UDF, etc.

These cases need to be split into two files, `load.groovy` and `xxxx.groovy`, placed in a folder, and tagged with the `restart_fe` group label, [example](https://github.com/apache/doris/pull/37118).
