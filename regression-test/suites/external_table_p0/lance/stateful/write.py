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
import re
import sys

import lance
import pyarrow as pa


def write(request):
    table = request["table"]
    if not re.fullmatch(r"history_lance_[a-f0-9]{32}_[0-9]+", table):
        raise ValueError("Unexpected test table")
    dataset = lance.dataset(f"s3://warehouse/lance/{table}.lance")
    action = request["action"]
    op = action["op"]
    if op in ("insert", "overwrite"):
        batch = pa.Table.from_arrays(list(zip(*action["rows"])), schema=dataset.schema)
        lance.write_dataset(batch, dataset.uri, mode="append" if op == "insert" else "overwrite")
    elif op in ("delete", "update"):
        predicate = f"id = {int(action['id'])} AND pt = {int(action['pt'])}"
        if op == "delete":
            dataset.delete(predicate)
        else:
            value = "NULL" if action["set"] is None else str(int(action["set"]))
            dataset.update({"v": value}, where=predicate)
    else:
        raise ValueError("Unexpected Lance operation")


if __name__ == "__main__":
    write(json.load(sys.stdin))
