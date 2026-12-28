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

"""Build ZoneMap pruning fixtures with lance_fixture_requirements.txt.

Publish this directory as s3://warehouse/lance/zonemap_pruning_v1. Each table has
six eight-row fragments. The partial table indexes its first four fragments;
the ambiguous table has two logical ZoneMaps on i64_value. expected_results.json
is an independent row-level oracle used to audit the generated Groovy .out file.

    python3 -m pip install -r lance_fixture_requirements.txt
    python3 lance_build_zonemap_pruning.py
    python3 lance_build_zonemap_pruning.py --check --check-out /path/to/test_lance_zonemap_pruning.out

IndexConfig is required: the string-form Python API ignores rows_per_zone.
The self-check asserts the effective zone size/count as well as fragment coverage.
"""

import argparse
import datetime as dt
import json
import math
import re
from pathlib import Path

import lance
from lance.indices import IndexConfig
import pyarrow as pa

ROWS_PER_FRAGMENT = 8
FRAGMENT_COUNT = 6
BMP = chr(0xE000)
SUPPLEMENTARY = chr(0x10000)
INDEX_COLUMNS = [
    ("gap_value", "gap_zonemap"), ("i64_value", "i64_zonemap"), ("flag", "flag_zonemap"),
    ("text_value", "text_zonemap"), ("large_text", "large_text_zonemap"),
    ("day_value", "day_zonemap"), ("ts_s", "ts_s_zonemap"),
    ("ts_ms", "ts_ms_zonemap"), ("ts_us", "ts_us_zonemap"),
    ("f32_value", "f32_zonemap"), ("f64_value", "f64_zonemap"),
    ("nan_value", "nan_zonemap"), ("zero_value", "zero_zonemap"),
    ("u64_value", "u64_zonemap"),
]


def fixture_table():
    ids = list(range(ROWS_PER_FRAGMENT * FRAGMENT_COUNT))
    text = [(["apple", "banana", None, "orange", "zebra", None][i // 8]
             if i // 8 != 2 else (BMP if i % 2 == 0 else SUPPLEMENTARY)) for i in ids]
    return pa.table({
        "id": pa.array(ids, pa.int64()),
        "i64_value": pa.array(ids, pa.int64()),
        "gap_value": pa.array([(i // 8) * 10000 + (0 if i % 8 < 4 else 1000) for i in ids], pa.int64()),
        "flag": pa.array([None if i >= 40 else bool((i // 8) % 2) for i in ids], pa.bool_()),
        "text_value": pa.array(text, pa.string()),
        "large_text": pa.array(text, pa.large_string()),
        "day_value": pa.array([dt.date(1970, 1, 1) + dt.timedelta(days=i - 16) for i in ids], pa.date32()),
        "ts_s": pa.array([i - 16 for i in ids], pa.timestamp("s")),
        "ts_ms": pa.array([i - 16 for i in ids], pa.timestamp("ms")),
        "ts_us": pa.array([i - 16 for i in ids], pa.timestamp("us")),
        "f32_value": pa.array([i / 10 for i in ids], pa.float32()),
        "f64_value": pa.array([i / 10 for i in ids], pa.float64()),
        "nan_value": pa.array([float("nan") if i == 32 else float(i) for i in ids], pa.float64()),
        "zero_value": pa.array([[-1.0, -0.0, 0.0, 1.0, 2.0, 3.0][i // 8] for i in ids], pa.float64()),
        "u64_value": pa.array([(1 << 63) + i for i in ids], pa.uint64()),
    })


def expected_ids():
    # Evaluate individual rows, independently of ZoneMap ranges and Doris query execution.
    rows = fixture_table().to_pylist()
    epoch = dt.datetime(1970, 1, 1)
    predicates = {
        "zone_gap": lambda r: r["gap_value"] == 50,
        "int_eq": lambda r: r["i64_value"] == 17,
        "int_range": lambda r: 16 <= r["i64_value"] < 24,
        "int_in": lambda r: r["i64_value"] in (17, 41),
        "int_absent": lambda r: r["i64_value"] < 0,
        "int_all": lambda r: r["i64_value"] >= 0,
        "bool_eq": lambda r: r["flag"] is True,
        "bool_null": lambda r: r["flag"] is None,
        "string_eq": lambda r: r["text_value"] == "banana",
        "string_unicode": lambda r: r["text_value"] == SUPPLEMENTARY,
        "large_string_unicode": lambda r: r["large_text"] == SUPPLEMENTARY,
        "string_null": lambda r: r["text_value"] is None,
        "string_not_null": lambda r: r["text_value"] is not None,
        "date_eq": lambda r: r["day_value"] == dt.date(1970, 1, 2),
        "date_before_epoch": lambda r: r["day_value"] < epoch.date(),
        "timestamp_seconds": lambda r: r["ts_s"] == epoch + dt.timedelta(seconds=1),
        "timestamp_millis": lambda r: r["ts_ms"] == epoch + dt.timedelta(milliseconds=1),
        "timestamp_micros": lambda r: r["ts_us"] == epoch + dt.timedelta(microseconds=1),
        "timestamp_before_epoch": lambda r: r["ts_us"] < epoch,
        "float32_eq": lambda r: r["f32_value"] == pa.scalar(1.7, pa.float32()).as_py(),
        "float64_eq": lambda r: r["f64_value"] == 1.7,
        "nan_bounds": lambda r: r["nan_value"] == 17.0,
        "signed_zero": lambda r: r["zero_value"] == 0.0,
        "unsigned_fallback": lambda r: r["u64_value"] == (1 << 63) + 17,
        "and_types": lambda r: r["i64_value"] == 17 and r["flag"] is False,
        "or_types": lambda r: r["i64_value"] == 17 or r["text_value"] == "banana",
        "partial_append": lambda r: r["i64_value"] >= 32,
    }
    return {name: [r["id"] for r in rows if predicate(r)] for name, predicate in predicates.items()}


def build(output):
    require_writer()
    if output.exists():
        raise FileExistsError(output)
    output.mkdir(parents=True)
    table = fixture_table()
    for name in ["indexed", "unindexed", "partial", "ambiguous"]:
        path = output / (name + ".lance")
        first = table.slice(0, 32) if name == "partial" else table
        dataset = lance.write_dataset(first, str(path), max_rows_per_file=8,
                                      max_rows_per_group=8, data_storage_version="2.2")
        if name != "unindexed":
            for column, index_name in INDEX_COLUMNS:
                dataset.create_scalar_index(column, IndexConfig("zonemap", {"rows_per_zone": 4}), name=index_name)
        if name == "partial":
            lance.write_dataset(table.slice(32), str(path), mode="append", max_rows_per_file=8,
                                max_rows_per_group=8, data_storage_version="2.2")
        if name == "ambiguous":
            dataset.create_scalar_index("i64_value", IndexConfig("zonemap", {"rows_per_zone": 4}),
                                        name="i64_zonemap_second", replace=False)
    (output / "expected_results.json").write_text(json.dumps(expected_ids(), indent=2) + "\n")
    check(output)


def require_writer():
    if not __debug__:
        raise RuntimeError("Fixture checks require assertions; do not use python -O")
    if lance.__version__ != "7.0.0":
        raise RuntimeError("Use lance_fixture_requirements.txt (pylance 7.0.0)")


def check(output):
    require_writer()
    expected = fixture_table().to_pylist()
    for name in ["indexed", "unindexed", "partial", "ambiguous"]:
        dataset = lance.dataset(str(output / (name + ".lance")))
        assert dataset.schema.equals(fixture_table().schema, check_metadata=False), name
        actual = dataset.to_table().to_pylist()
        assert len(actual) == len(expected) == 48, name
        for left, right in zip(actual, expected):
            for column in left:
                a, b = left[column], right[column]
                assert a == b or (column == "nan_value" and math.isnan(a) and math.isnan(b)), (name, column, a, b)
                if column == "zero_value" and b == 0.0:
                    assert math.copysign(1.0, a) == math.copysign(1.0, b), (name, column, a, b)
        fragments = dataset.get_fragments()
        assert len(fragments) == FRAGMENT_COUNT, name
        for number, fragment in enumerate(fragments):
            assert fragment.to_table(columns=["id"])["id"].to_pylist() == list(range(number * 8, number * 8 + 8))
        indexes = dataset.list_indices()
        expected_indexes = {} if name == "unindexed" else {index_name: column for column, index_name in INDEX_COLUMNS}
        if name == "ambiguous":
            expected_indexes["i64_zonemap_second"] = "i64_value"
        assert {index["name"] for index in indexes} == set(expected_indexes), (name, indexes)
        for index in indexes:
            assert index["type"] == "ZoneMap", index
            assert index["fields"] == [expected_indexes[index["name"]]], (name, index)
            covered_fragments = 4 if name == "partial" else 6
            assert index["fragment_ids"] == set(range(covered_fragments)), (name, index)
            segment_stats = dataset.index_statistics(index["name"])["indices"]
            assert len(segment_stats) == 1, (name, index, segment_stats)
            assert segment_stats[0]["rows_per_zone"] == 4, (name, index, segment_stats)
            assert segment_stats[0]["num_zones"] == covered_fragments * 2, (name, index, segment_stats)
        assert json.loads((output / "expected_results.json").read_text()) == expected_ids()
    print("Verified ZoneMap fixtures: indexed, unindexed, partial, ambiguous; 6 fragments x 8 rows")


def check_regression_output(result_file):
    expected = expected_ids()
    expected_labels = {name + suffix for name in expected if name != "partial_append"
                       for suffix in ("_indexed", "_unindexed")}
    expected_labels.update(["partial_append", "partial_match", "partial_absent", "ambiguous"])
    parts = re.split(r"^-- !([^\n]+) --\n", result_file.read_text(), flags=re.M)
    labels = []
    for label, body in zip(parts[1::2], parts[2::2]):
        name = re.sub(r"_(indexed|unindexed)$", "", label)
        name = {"partial_match": "int_eq", "partial_absent": "int_absent", "ambiguous": "int_eq"}.get(name, name)
        actual = [int(line.strip()) for line in body.strip().splitlines() if line.strip()]
        assert actual == expected[name], (label, actual, expected[name])
        labels.append(label)
    assert len(labels) == len(set(labels)), "Duplicate output labels"
    assert set(labels) == expected_labels, (set(labels), expected_labels)
    print(f"Verified {len(labels)} Groovy output sections against the independent row oracle")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=Path(__file__).parent /
                        "preinstalled_data/lance/zonemap_pruning_v1")
    parser.add_argument("--check", action="store_true")
    parser.add_argument("--check-out", type=Path, help="Audit the framework-generated Groovy result file")
    args = parser.parse_args()
    (check if args.check else build)(args.output)
    if args.check_out:
        check_regression_output(args.check_out)
