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
    if pa.types.is_map(dtype):
        return [(key, convert(item, dtype.item_type)) for key, item in value.items()]
    if pa.types.is_struct(dtype):
        return {field.name: convert(value[field.name], field.type) for field in dtype}
    return value


def batches(schema, action):
    # Expand the eight patterns in bounded chunks. The history stores only the recipe.
    templates = {}
    for field in schema:
        if field.name in ("id", "v", "n", "pt", "extra", "renamed_extra", "row_token"):
            continue
        values = [convert(row[field.name], field.type) for row in action["samples"]]
        templates[field.name] = pa.array(values, type=field.type)

    for start in range(0, action["count"], 8192):
        ids = range(start, min(start + 8192, action["count"]))
        indices = pa.array([(i + action["offset"]) % 8 for i in ids], type=pa.int32())
        data = {"row_token": [f"r-{i}-{action['batch']}" for i in ids],
                "id": ids, "v": [action["batch"]] * len(ids), "n": [action["offset"]] * len(ids),
                "pt": [i % action["partitions"] for i in ids], "extra": [action["batch"]] * len(ids)}
        data["renamed_extra"] = data["extra"]
        arrays = [templates[f.name].take(indices) if f.name in templates else pa.array(data[f.name], type=f.type)
                  for f in schema]
        yield pa.RecordBatch.from_arrays(arrays, schema=schema)


def check_index(dataset):
    indices = [index for index in dataset.list_indices() if "id" in index["fields"]]
    if len(indices) != 1 or set(indices[0]["fragment_ids"]) != {f.fragment_id for f in dataset.get_fragments()}:
        raise AssertionError(f"Incomplete scalar index coverage: {indices}")


def write(request):
    table = request["table"]
    if not re.fullmatch(r"history_lance_[a-f0-9]{32}_[0-9]+", table):
        raise ValueError("Unexpected test table")
    uri = f"s3://warehouse/lance/{table}.lance"
    action = request["action"]
    op = action["op"]
    if op == "initSearch":
        schema = pa.schema([(key, pa.int32()) for key in ("id", "v", "n", "pt")] +
                           [("embedding", pa.list_(pa.float32(), 4)), ("body", pa.string())])
        lance.write_dataset(schema.empty_table(), uri)
        return
    dataset = lance.dataset(uri)
    if "samples" in action:
        reader = pa.RecordBatchReader.from_batches(dataset.schema, batches(dataset.schema, action))
        lance.write_dataset(reader, dataset.uri, mode="append" if op == "insert" else "overwrite")
    elif op in ("insert", "overwrite", "merge"):
        arrays = list(zip(*action["rows"]))
        if "embedding" in dataset.schema.names:
            arrays += [[[key % 256, 0, 0, 0] for key in arrays[0]],
                       ["even" if key % 2 == 0 else "odd" for key in arrays[0]]]
        batch = pa.Table.from_arrays(arrays, schema=dataset.schema)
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
    elif op == "createVectorIndex":
        dataset.create_index("embedding", "IVF_FLAT", metric="L2", num_partitions=1,
                             name="embedding_idx", replace=True)
    elif op == "createTextIndex":
        dataset.create_scalar_index("body", "INVERTED", name="body_idx", replace=True, with_position=True)
    elif op == "createTag":
        dataset.tags.create("saved_state", dataset.version)
    elif op == "replaceTag":
        dataset.tags.update("saved_state", dataset.version)
    elif op == "dropTag":
        dataset.tags.delete("saved_state")
        if "saved_state" in dataset.tags.list():
            raise AssertionError("Tag still present")
    elif op == "createBranch":
        dataset.create_branch("history_branch")
    elif op == "copyToBranch":
        branch = dataset.checkout_version(("history_branch", None))
        batch = dataset.to_table(filter=f"pt = {int(action['pt'])}")
        lance.write_dataset(batch, branch, mode="append")
    elif op == "dropBranch":
        dataset.branches.delete("history_branch")
        if "history_branch" in dataset.branches.list():
            raise AssertionError("Branch still present")
    elif op == "optimizeIndex":
        dataset.optimize.optimize_indices()
        check_index(dataset)
    elif op == "dropIndex":
        indices = [index["name"] for index in dataset.list_indices() if "id" in index["fields"]]
        if len(indices) != 1:
            raise AssertionError(f"Expected one id index, got {indices}")
        dataset.drop_index(indices[0])
        if any("id" in index["fields"] for index in dataset.list_indices()):
            raise AssertionError("Scalar index still present")
    elif op == "createIndex":
        # A stable name replaces the old index even when its algorithm changes.
        dataset.create_scalar_index("id", action.get("kind", "BTREE"), name="id_idx", replace=True)
        check_index(dataset)
    else:
        raise ValueError("Unexpected Lance operation")


if __name__ == "__main__":
    write(json.load(sys.stdin))
