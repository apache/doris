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

"""Canonical Fluss producer inputs and validation of the data-only image."""
import argparse
import datetime
import importlib
import json
from pathlib import Path
import re
import subprocess
import sys
import tarfile

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT.parents[1]))
common = importlib.import_module("prebake-common")
from scripts.verify_fixture import DIRECTORIES, REMOTE, require

INPUTS = common.ordered([
    "fluss.env.tpl", "fluss.yaml.tpl", "fixture-jars.manifest", "fetch-paimon-s3.sh",
    "scripts/fluss-job-control.sh", "scripts/run-init-sql.sh", "scripts/run-minio.sh",
    "scripts/run-zookeeper-probe.sh", "sql/init.sql", "sql/init-lake-tail.sql",
    "sql/lake-row-counts.sql", "sql/lake-readable-counts.sql",
])


def identity():
    templates = (ROOT / "fluss.env.tpl").read_text() + (ROOT / "fluss.yaml.tpl").read_text()
    images = re.findall(r"^(?:    image: |FLUSS_\w+_IMAGE=)([^$\s]+)$", templates, re.M)
    require(len(set(images)) == 4 and all(re.fullmatch(r"[^@]+@sha256:" + common.HEX, image)
                                          for image in images), "expected four pinned images")
    fields = {"component": "fluss", "schema_version": 1, "builder_revision": 1,
              "platform": "linux/amd64", "remote_root": REMOTE}
    fields["fingerprint"] = common.hash_fields(common.file_hash(ROOT, INPUTS), sorted(fields.items()))
    return fields


def clean_commit():
    def git(*args):
        return subprocess.check_output(["git", *args], cwd=ROOT)

    require(set(git("ls-files", "-z", "--", *INPUTS).decode().split("\0")) >= set(INPUTS),
            "all snapshot inputs must be tracked")
    require(not git("diff", "--name-only", "HEAD", "--", *INPUTS), "commit snapshot inputs first")
    return git("rev-parse", "HEAD").decode().strip()


def check_archive(stream):
    # Reject links, special files and escaping/duplicate members before extraction.
    required = set(DIRECTORIES) | {"receipt.json", "state/tablet/.fluss_cleanshutdown",
                                   "state/tablet/recovery-point-offset-checkpoint",
                                   "state/tablet/high-watermark-checkpoint"}
    seen = set()
    with tarfile.open(fileobj=stream, mode="r|gz") as tar:
        for entry in tar:
            name = entry.name.rstrip("/")
            require(name not in seen and not set(name.split("/")) & {"", ".", ".."},
                    "invalid archive path")
            require(entry.isfile() or entry.isdir(), "unexpected archive member type")
            require(not entry.mode & 0o6000, "unexpected archive permissions")
            if name == "receipt.json":
                require(entry.isfile(), "invalid receipt")
            else:
                require(any(name == d or name.startswith(d + "/") for d in DIRECTORIES),
                        "archive entry outside Fluss state")
            seen.add(name)
    require(required <= seen, f"missing snapshot members: {sorted(required - seen)}")


def manifest(directory, create):
    expected = identity()
    path = directory / "manifest.json"
    if create:
        archive = directory / "snapshot.tar.gz"
        with archive.open("rb") as stream:
            check_archive(stream)
        expected.update(source_commit=clean_commit(),
                        created_at=datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                        snapshot_sha256=common.sha256(archive).hex(), snapshot_size_bytes=archive.stat().st_size)
        path.write_text(json.dumps(expected, sort_keys=True, indent=2) + "\n")
    else:
        require(path.is_file() and not path.is_symlink(), "invalid manifest")
        data = json.loads(path.read_bytes())
        size = data["snapshot_size_bytes"]
        require(type(size) is int and size > 0, "invalid archive size")
        common.validate_manifest(data, dict(expected, snapshot_size_bytes=size))
        print(size, data["snapshot_sha256"])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("fingerprint", "clean", "manifest", "validate", "check-archive"))
    parser.add_argument("directory", type=Path, nargs="?")
    args = parser.parse_args()
    if args.command == "fingerprint":
        print(identity()["fingerprint"])
    elif args.command == "clean":
        clean_commit()
    elif args.command == "check-archive":
        check_archive(sys.stdin.buffer)
    else:
        require(args.directory, "missing manifest directory")
        manifest(args.directory, args.command == "manifest")


if __name__ == "__main__":
    try:
        main()
    except (ValueError, OSError, TypeError, KeyError, EOFError, tarfile.TarError, subprocess.CalledProcessError) as exc:
        sys.exit(f"Fluss snapshot: {exc}")
