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

import argparse
import json
from pathlib import Path
from uuid import UUID

import lance
import pyarrow as pa


UUID_TEXT = [
    "00112233-4455-6677-8899-aabbccddeeff",
    "fedcba98-7654-3210-8123-456789abcdef",
    "00000000-0000-0000-0000-000000000000",
    "ffffffff-ffff-ffff-ffff-ffffffffffff",
    None,
]


def uuid_array(values, registered=True):
    data = pa.array([UUID(v).bytes if v is not None else None for v in values], type=pa.binary(16))
    return pa.ExtensionArray.from_storage(pa.uuid(), data) if registered else data


def expected_table(registered):
    uuid_type = pa.uuid() if registered else pa.binary(16)
    metadata = None if registered else {b"ARROW:extension:name": b"arrow.uuid"}
    uuid_field = lambda name: pa.field(name, uuid_type, metadata=metadata)
    mask = pa.array([False, False, False, False, True])
    values = uuid_array(UUID_TEXT, registered)
    items = pa.ListArray.from_arrays(
        pa.array([0, 3, 4, 4, 5, 5], type=pa.int32()),
        uuid_array([UUID_TEXT[0], None, UUID_TEXT[2], UUID_TEXT[1], None], registered),
        type=pa.list_(uuid_field("item")),
        mask=mask,
    )
    payload = pa.StructArray.from_arrays(
        [uuid_array([UUID_TEXT[0], UUID_TEXT[1], UUID_TEXT[2], None, None], registered)],
        fields=[uuid_field("u")],
        mask=mask,
    )
    lookup = pa.MapArray.from_arrays(
        pa.array([0, 2, 3, 3, 4, 4], type=pa.int32()),
        pa.array(["first", "missing", "high", "empty"]),
        uuid_array([UUID_TEXT[0], None, UUID_TEXT[1], None], registered),
        type=pa.map_(pa.field("key", pa.string(), nullable=False), uuid_field("value")),
        mask=mask,
    )
    raw = pa.array([bytes(range(16)), b"\xff" * 16, b"\x00" * 16, b"\x55" * 16, None], type=pa.binary(16))
    return pa.Table.from_arrays(
        [pa.array([1, 2, 3, 4, 5], type=pa.int32()), values, items, payload, lookup, raw],
        schema=pa.schema([
            pa.field("id", pa.int32()), uuid_field("u"),
            pa.field("items", items.type), pa.field("payload", payload.type),
            pa.field("lookup", lookup.type), pa.field("raw", raw.type),
        ]),
    )


def canonical(value):
    if isinstance(value, UUID):
        return str(value)
    if isinstance(value, bytes):
        return value.hex()
    if isinstance(value, dict):
        return {k: canonical(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [canonical(v) for v in value]
    return value


def build(root):
    if not __debug__:
        raise RuntimeError("Fixture validation requires running Python without -O")
    assert lance.__version__ == "7.0.0", lance.__version__
    assert pa.__version__ == "25.0.0", pa.__version__
    root.mkdir(parents=True, exist_ok=True)
    report = {"pylance": lance.__version__, "pyarrow": pa.__version__, "datasets": {}}
    for registered in (True, False):
        name = "uuid_canonical" if registered else "uuid_metadata"
        path = root / (name + ".lance")
        expected = expected_table(registered)
        if path.exists():
            raise FileExistsError(path)
        lance.write_dataset(expected, str(path), data_storage_version="2.2")
        actual = lance.dataset(str(path)).to_table()
        # Registered extensions may be reconstructed from metadata when Lance reopens the file.
        if registered:
            assert actual.equals(expected, check_metadata=True), (actual.schema, expected.schema)
        else:
            canonical_expected = expected_table(True)
            assert actual.equals(canonical_expected, check_metadata=True), (actual.schema, canonical_expected.schema)
        assert actual.column("u").to_pylist() == [UUID(v) if v is not None else None for v in UUID_TEXT]
        assert actual.column("u").type == pa.uuid(), actual.column("u").type
        assert actual.column("raw").type == pa.binary(16), actual.column("raw").type
        assert actual.column("u").chunk(0).storage[0].as_py() == UUID(UUID_TEXT[0]).bytes
        report["datasets"][name] = {
            "schema": str(actual.schema), "rows": canonical(actual.to_pylist()),
            "rows_equal": True, "uuid_type_preserved": True, "raw_fixed16_preserved": True,
        }
        print(f"VERIFIED {name}: rows={actual.num_rows}, scalar/list/struct/map UUID and raw fixed16 preserved")
    (root / "independent-oracle.json").write_text(json.dumps(report, indent=2) + "\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("output", type=Path)
    build(parser.parse_args().output)
