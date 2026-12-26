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

"""Build the column-case fixtures with lance_fixture_requirements.txt.

The standard MinIO mirror publishes them under warehouse/lance/, where test_lance_s3_tvf and
test_s3_tvf_column_name_case read them through the s3() table function. Lance and Parquet name
columns case-sensitively and Doris does not: column_case.lance has one mixed-case column, which
keeps its spelling, and column_case_conflict.lance has two columns whose names differ only in
case, which Doris refuses. column_case_sigma.lance and column_case_sigma.parquet have columns Σ
and ς, which are equal ignoring case but have different lower cases (σ and ς), so Doris, as
Spark does, takes them for two names.
"""

import argparse
from pathlib import Path

import lance
import pyarrow as pa
import pyarrow.parquet as pq


def expected_tables() -> dict:
    mixed_case = pa.Table.from_pylist(
        [{"row_id": 1, "UserName": "a"}, {"row_id": 2, "UserName": "b"}, {"row_id": 3, "UserName": "c"}],
        schema=pa.schema([("row_id", pa.int32()), ("UserName", pa.string())]))
    conflict = pa.Table.from_pylist(
        [{"id": 1, "ID": 2}], schema=pa.schema([("id", pa.int32()), ("ID", pa.int32())]))
    sigma = pa.Table.from_pylist(
        [{"row_id": 1, "Σ": 10, "ς": 100}, {"row_id": 2, "Σ": 20, "ς": 200}],
        schema=pa.schema([("row_id", pa.int32()), ("Σ", pa.int32()), ("ς", pa.int32())]))
    # A Parquet file's column names fold only their ASCII letters in Doris: UserName shows as username.
    sigma_parquet = pa.Table.from_pylist(
        [{"row_id": 1, "UserName": "a", "Σ": 10, "ς": 100}, {"row_id": 2, "UserName": "b", "Σ": 20, "ς": 200}],
        schema=pa.schema([("row_id", pa.int32()), ("UserName", pa.string()),
                          ("Σ", pa.int32()), ("ς", pa.int32())]))
    return {"column_case.lance": mixed_case, "column_case_conflict.lance": conflict,
            "column_case_sigma.lance": sigma, "column_case_sigma.parquet": sigma_parquet}


def read(path: Path) -> pa.Table:
    return pq.read_table(path) if path.suffix == ".parquet" else lance.dataset(str(path)).to_table()


def write(table: pa.Table, path: Path) -> None:
    if path.suffix == ".parquet":
        pq.write_table(table, path)
    else:
        lance.write_dataset(table, str(path), data_storage_version="2.2")


def check_pinned_writer() -> None:
    if not __debug__:
        raise RuntimeError("Fixture verification requires assertions; do not use python -O")
    if lance.__version__ != "7.0.0":
        raise RuntimeError("Use the pinned pylance 7.0.0 fixture writer")


def check(output_dir: Path) -> None:
    check_pinned_writer()
    for name, expected in expected_tables().items():
        # Validate the persisted field names with their case, and the values.
        actual = read(output_dir / name)
        assert actual.equals(expected), f"column-case fixture differs from expected data: {output_dir / name}"
        print(f"Verified the column-case fixture at {output_dir / name}")


def build(output_dir: Path) -> None:
    check_pinned_writer()
    tables = expected_tables()
    for name in tables:
        if (output_dir / name).exists():
            raise FileExistsError(output_dir / name)
    for name, table in tables.items():
        write(table, output_dir / name)
    check(output_dir)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", type=Path, default=Path(__file__).parent / "preinstalled_data/lance")
    parser.add_argument("--check", action="store_true", help="Verify the committed fixtures without rebuilding")
    args = parser.parse_args()
    (check if args.check else build)(args.output_dir)
