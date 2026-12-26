#!/usr/bin/env python
# encoding: utf-8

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

import json

import pytest
from dbt.tests.util import relation_from_name, run_dbt


class TestDorisAutoPartition:
    @pytest.fixture(scope="class")
    def models(self):
        return {
            "events.sql": """
select
{% if is_incremental() %}
    nullif(event_day, date '1970-01-01') as event_day,
{% else %}
    event_day,
{% endif %}
    region
from {{ target.schema }}.incoming
""",
            "schema.yml": """
version: 2
models:
  - name: events
    config:
      materialized: incremental
      incremental_strategy: append
      distributed_by: [event_day]
      properties: {replication_num: '1'}
      auto_partition: "{{ var('partition', none) }}"
      partition_by: "{{ var('manual_column', none) }}"
      partition_by_init: "{{ var('bounds', none) }}"
""",
        }

    @pytest.fixture(autouse=True)
    def incoming(self, project):
        project.run_sql("create table incoming (event_day date not null, region varchar(8) not null) "
                        "distributed by hash(event_day) buckets 1 properties ('replication_num'='1')")
        yield
        project.run_sql("drop table if exists events")
        project.run_sql("drop table if exists incoming")

    @pytest.mark.parametrize("partition", [
        {"type": "range", "column": "event_day", "granularity": "day"},
        {"type": "list", "columns": ["region", "event_day"]},
    ])
    def test_new_and_existing_partitions(self, project, partition):
        args = ["run", "--vars", json.dumps({"partition": partition})]
        for day, region, count in [(1, "west", 1), (2, "east", 2), (2, "east", 2)]:
            project.run_sql("truncate table incoming")
            project.run_sql(f"insert into incoming values ('2025-01-0{day}', '{region}')")
            run_dbt(args)
            target = relation_from_name(project.adapter, "events")
            assert len(project.run_sql(f"show partitions from {target}", fetch="all")) == count
        assert project.run_sql(f"select count(*) from {target}", fetch="one")[0] == 3

    def test_invalid_granularity(self, project):
        results = run_dbt(["run", "--vars",
                           "{partition: {type: range, column: event_day, granularity: invalid}}"],
                          expect_pass=False)
        assert "valid date_trunc granularity" in results[0].message

    def test_manual_range(self, project):
        variables = {"manual_column": "event_day",
                     "bounds": ["partition p1 values less than ('2025-02-01')"]}
        run_dbt(["run", "--vars", json.dumps(variables)])
        target = relation_from_name(project.adapter, "events")
        ddl = project.run_sql(f"show create table {target}", fetch="one")[1]
        assert "PARTITION BY RANGE" in ddl.upper()
        assert "AUTO PARTITION" not in ddl.upper()

    def test_conflicting_partition(self, project):
        variables = {"manual_column": "event_day",
                     "partition": {"type": "list", "columns": ["region"]}}
        results = run_dbt(["run", "--vars", json.dumps(variables)], expect_pass=False)
        assert "auto_partition conflicts with partition_by" in results[0].message
