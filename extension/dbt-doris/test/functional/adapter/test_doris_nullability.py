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


MODEL = """
select cast({{ 'null' if var('bad', false) else 1 }} as bigint) as id,
       cast(null as varchar(20)) as note, 5 as inferred
"""

SCHEMA = """
version: 2
models:
  - name: orders
    config:
      materialized: "{{ var('materialization', 'table') }}"
      contract: {enforced: true}
      on_schema_change: fail
      unique_key: "{{ var('key', none) }}"
      distributed_by: [id]
      properties: {replication_num: '1'}
    columns:
      - name: id
        quote: true
        data_type: bigint
        constraints: [{type: not_null}]
      - name: note
        data_type: varchar(20)
        config: {meta: {doris: {nullable: true}}}
      - name: inferred
        data_type: int
"""


class TestDorisNullability:
    @pytest.fixture(scope="class")
    def models(self):
        return {"orders.sql": MODEL, "schema.yml": SCHEMA}

    @pytest.mark.parametrize(("materialization", "key"), [
        ("table", None), ("incremental", None), ("incremental", ["id"]),
    ])
    def test_rebuild_and_invalid_input(self, project, materialization, key):
        def run(*flags, bad=False):
            variables = {"materialization": materialization, "key": key, "bad": bad}
            return run_dbt(["run", *flags, "--vars", json.dumps(variables)], expect_pass=not bad)

        failed = run(bad=True)
        assert "not null" in failed[0].message.lower()
        assert not project.run_sql("show tables like 'orders'", fetch="all")
        run("--full-refresh")
        target = relation_from_name(project.adapter, "orders")
        columns = project.run_sql(f"describe {target}", fetch="all")
        assert {row[0]: row[2] for row in columns} == {"id": "No", "note": "Yes", "inferred": "Yes"}
        run()
        expected_rows = 2 if materialization == "incremental" and key is None else 1
        results = run("--full-refresh", bad=True)
        assert "not null" in results[0].message.lower()
        assert project.run_sql(f"select count(*), count(note) from {target}", fetch="one") == (expected_rows, 0)
        project.run_sql(f"drop table {target}")


class TestDorisConflictingNullability:
    @pytest.fixture(scope="class")
    def models(self):
        conflicting = SCHEMA.replace("quote: true", "config: {meta: {doris: {nullable: true}}}")
        return {"orders.sql": MODEL, "schema.yml": conflicting}

    def test_conflicting_declaration(self, project):
        result = run_dbt(["run"], expect_pass=False)
        assert "Column 'id'" in result[0].message
        assert "cannot be combined with not_null" in result[0].message
