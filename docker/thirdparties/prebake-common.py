#!/usr/bin/env python3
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

"""Canonical byte ordering and strict metadata checks for fixture snapshots."""
import datetime
import hashlib
import re

HEX = r"[0-9a-f]{64}"


def require(condition, message):
    if not condition:
        raise ValueError(message)


def sha256(path):
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.digest()


def ordered(paths):
    return sorted(paths, key=lambda p: p.encode("utf-8"))


def file_hash(root, names):
    digest = hashlib.sha256()
    for name in names:
        path = root / name
        require(path.is_file() and not path.is_symlink(), f"invalid fixture input: {name}")
        digest.update(name.encode("utf-8") + b"\0" + sha256(path))
    return digest


def hash_fields(digest, fields):
    for key, value in fields:
        digest.update(f"{key}={value}\0".encode("utf-8"))
    return digest.hexdigest()


def validate_manifest(data, expected):
    require(isinstance(data, dict) and set(data) == set(expected) | {
        "source_commit", "created_at", "snapshot_sha256"}, "invalid manifest fields")
    for key, value in expected.items():
        require(type(data[key]) is type(value) and data[key] == value, f"manifest mismatch: {key}")
    require(re.fullmatch(r"[0-9a-f]{40}", data["source_commit"]), "invalid source_commit")
    datetime.datetime.strptime(data["created_at"], "%Y-%m-%dT%H:%M:%SZ")
    require(isinstance(data["snapshot_sha256"], str) and re.fullmatch(HEX, data["snapshot_sha256"]),
            "manifest mismatch: snapshot_sha256")
