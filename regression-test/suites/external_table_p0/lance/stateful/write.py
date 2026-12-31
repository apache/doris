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

import datetime
import decimal
import json
import re
import sys

import lance
import pyarrow as pa


def convert(value, dtype):
    if value is None:
        return None
    if pa.types.is_date(dtype):
        return datetime.date.fromisoformat(value)
    if pa.types.is_timestamp(dtype):
        return datetime.datetime.fromisoformat(value)
    if pa.types.is_decimal(dtype):
        return decimal.Decimal(value)
    if pa.types.is_binary(dtype) or pa.types.is_large_binary(dtype):
        return bytes.fromhex(value)
    if pa.types.is_list(dtype) or pa.types.is_large_list(dtype):
        return [convert(item, dtype.value_type) for item in value]
    if pa.types.is_struct(dtype):
        return {field.name: convert(value[field.name], field.type) for field in dtype}
    return value


def batches(schema, action):
    # Expand the eight patterns in bounded chunks. The history stores only the recipe.
    templates = {}
    for field in schema:
        if field.name in ("id", "v", "n", "pt", "extra", "row_token"):
            continue
        values = [convert(row[field.name], field.type) for row in action["samples"]]
        templates[field.name] = pa.array(values, type=field.type)

    for start in range(0, action["count"], 8192):
        ids = range(start, min(start + 8192, action["count"]))
        indices = pa.array([(i + action["offset"]) % 8 for i in ids], type=pa.int32())
        data = {"row_token": [f"r-{i}-{action['batch']}" for i in ids],
                "id": ids, "v": [action["batch"]] * len(ids), "n": [action["offset"]] * len(ids),
                "pt": [i % action["partitions"] for i in ids], "extra": [action["batch"]] * len(ids)}
        arrays = [templates[f.name].take(indices) if f.name in templates else pa.array(data[f.name], type=f.type)
                  for f in schema]
        yield pa.RecordBatch.from_arrays(arrays, schema=schema)


def write(request):
    table = request["table"]
    if not re.fullmatch(r"history_lance_[a-f0-9]{32}_[0-9]+", table):
        raise ValueError("Unexpected test table")
    dataset = lance.dataset(f"s3://warehouse/lance/{table}.lance")
    action = request["action"]
    op = action["op"]
    if "samples" in action:
        reader = pa.RecordBatchReader.from_batches(dataset.schema, batches(dataset.schema, action))
        lance.write_dataset(reader, dataset.uri, mode="append" if op == "insert" else "overwrite")
    elif op in ("insert", "overwrite", "merge"):
        batch = pa.Table.from_arrays(list(zip(*action["rows"])), schema=dataset.schema)
        if op == "merge":
            (dataset.merge_insert(["id", "pt"])
             .when_matched_update_all()
             .when_not_matched_insert_all()
             .execute(batch))
            return
        lance.write_dataset(batch, dataset.uri, mode="append" if op == "insert" else "overwrite")
    elif op in ("delete", "update"):
        predicate = action["where"]
        if op == "delete":
            dataset.delete(predicate)
        else:
            value = "NULL" if action["set"] is None else str(int(action["set"]))
            dataset.update({action.get("column", "v"): value}, where=predicate)
    elif op == "deleteAll":
        dataset.delete("true")
    elif op == "restore":
        dataset.checkout_version(int(action["version"])).restore()
    elif op == "compact":
        metrics = dataset.optimize.compact_files()
        if action.get("requireRewrite") and not (metrics.fragments_removed and metrics.fragments_added):
            raise AssertionError(f"Expected a fragment rewrite, got {metrics}")
    elif op == "dropIndex":
        indices = [index["name"] for index in dataset.list_indices() if "id" in index["fields"]]
        if len(indices) != 1:
            raise AssertionError(f"Expected one id index, got {indices}")
        dataset.drop_index(indices[0])
        if any("id" in index["fields"] for index in dataset.list_indices()):
            raise AssertionError("Scalar index still present")
    elif op == "createIndex":
        dataset.create_scalar_index("id", "BTREE", replace=True)
        if not any("id" in index["fields"] for index in dataset.list_indices()):
            raise AssertionError("Missing scalar index")
    else:
        raise ValueError("Unexpected Lance operation")


if __name__ == "__main__":
    write(json.load(sys.stdin))
