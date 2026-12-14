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

"""Canonical Iceberg snapshot inputs and offline validation. No Docker SDK."""
import argparse
import datetime
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tarfile

ROOT = Path(__file__).resolve().parent
SNAPSHOT_FORMAT = 1
BUILDER_REVISION = 1
FILES = (
    "fixture-archives.manifest", "prepare-data.sh", "prepare-jars.sh",
    "prepare-paimon-jars.sh", "entrypoint.sh.tpl", "spark-defaults.conf",
    "iceberg.yaml.tpl", "scripts/init-warehouse.sh",
)
TREES = ("scripts/create_preinstalled_scripts", "scripts/preinstalled_data")
DIRECTORIES = ("input/pgdata", "input/minio_data", "output/spark-warehouse")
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


def input_files(root):
    paths = list(FILES)
    for name in TREES:
        tree = root / name
        require(tree.is_dir() and not tree.is_symlink(), f"missing input tree: {name}")
        for path in tree.rglob("*"):
            require(not path.is_symlink(), f"symlink in fixture inputs: {path}")
            if not path.is_dir():
                paths.append(path.relative_to(root).as_posix())
    return sorted(paths, key=lambda p: p.encode("utf-8"))


def file_hash(root, names):
    digest = hashlib.sha256()
    for name in names:
        path = root / name
        require(path.is_file() and not path.is_symlink(), f"invalid fixture input: {name}")
        digest.update(name.encode("utf-8") + b"\0" + sha256(path))
    return digest


def postgres_image():
    # Use the same default as Compose. Do not duplicate its digest here.
    default = re.search(r"\$\{ICEBERG_POSTGRES_IMAGE:-([^}]+)\}",
                        (ROOT / "iceberg.yaml.tpl").read_text(encoding="utf-8"))
    require(default, "cannot resolve default ICEBERG_POSTGRES_IMAGE")
    image = os.environ.get("ICEBERG_POSTGRES_IMAGE") or default[1]
    require(re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9./_:-]*@sha256:" + HEX, image),
            "snapshot not applicable: ICEBERG_POSTGRES_IMAGE must be pinned by digest")
    return image


def fingerprint(root, image, platform):
    h = file_hash(root, input_files(root))
    for key, value in (("postgres_image", image), ("platform", platform),
                       ("snapshot_format", SNAPSHOT_FORMAT), ("builder_revision", BUILDER_REVISION)):
        h.update(f"{key}={value}\0".encode("utf-8"))
    return h.hexdigest()


def seed():
    for line in (ROOT / FILES[0]).read_text(encoding="utf-8").splitlines():
        fields = line.partition("#")[0].split()
        if fields and fields[0] == "iceberg_data":
            require(len(fields) == 3 and re.fullmatch(HEX, fields[2]), "invalid fixture manifest")
            return fields[1], fields[2]
    raise ValueError("missing iceberg_data archive")


def clean_commit():
    def git(*args):
        return subprocess.check_output(["git", *args], cwd=ROOT)

    tracked = set(git("ls-files", "-z", "--", *FILES, *TREES).decode().split("\0"))
    # Include ignored files: find and mc see them too.
    extra = set(input_files(ROOT)) - tracked
    require(not extra, f"untracked snapshot inputs: {sorted(extra)}")
    require(not git("diff", "--name-only", "HEAD", "--", *FILES, *TREES),
            "commit fixture inputs before exporting")
    return git("rev-parse", "HEAD").decode().strip()


def check_archive(path):
    # Validate all members before giving the archive to the namespace helper.
    required = set(DIRECTORIES) | {"input/pgdata/pg_wal", "input/minio_data/.minio.sys",
                                   "input/minio_data/warehouse"}
    version = False
    with tarfile.open(path, "r|gz") as archive:
        for item in archive:
            name = item.name.rstrip("/")
            require(item.isdir() or item.isfile(), f"invalid snapshot entry type: {name}")
            require(not set(name.split("/")) & {"", ".", ".."} and
                    any(name == d or name.startswith(d + "/") for d in DIRECTORIES),
                    f"unexpected snapshot path: {name}")
            if name.startswith("input/minio_data/"):
                require(name.split("/")[2] in ("warehouse", ".minio.sys"),
                        f"unexpected MinIO bucket: {name}")
            if item.isdir():
                required.discard(name)
            if name == "input/pgdata/PG_VERSION" and item.isfile():
                version = True
            require(name != "input/pgdata/postmaster.pid", "PostgreSQL was not stopped")
    require(not required and version, f"incomplete snapshot: PG_VERSION={version}, missing {sorted(required)}")


def manifest(directory, pg_major, create):
    archive = directory / "snapshot.tar.gz"
    path = directory / "manifest.json"
    require(archive.is_file() and not archive.is_symlink(), "expected a regular snapshot archive")
    expected = {
        "schema_version": SNAPSHOT_FORMAT,
        "builder_revision": BUILDER_REVISION,
        "fingerprint": fingerprint(ROOT, postgres_image(), "linux/amd64"),
        "platform": "linux/amd64",
        "postgres_image": postgres_image(),
        "postgres_major": pg_major,
        "fixture_archive_sha256": seed()[1],
        "snapshot_size_bytes": archive.stat().st_size,
    }
    if create:
        expected.update(source_commit=clean_commit(),
                        created_at=datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"))
    else:
        require(path.is_file() and not path.is_symlink(), "expected a regular snapshot manifest")
        data = json.loads(path.read_text(encoding="utf-8"))
        require(isinstance(data, dict) and set(data) == set(expected) | {
            "source_commit", "created_at", "snapshot_sha256"}, "invalid manifest fields")
        for k, v in expected.items():
            require(type(data[k]) is type(v) and data[k] == v, f"manifest mismatch: {k}")
        require(re.fullmatch(r"[0-9a-f]{40}", data["source_commit"]), "invalid source_commit")
        datetime.datetime.strptime(data["created_at"], "%Y-%m-%dT%H:%M:%SZ")
    expected["snapshot_sha256"] = sha256(archive).hex()
    if not create:
        require(data["snapshot_sha256"] == expected["snapshot_sha256"],
                "manifest mismatch: snapshot_sha256")
    check_archive(archive)
    if create:
        path.write_text(json.dumps(expected, sort_keys=True, indent=2) + "\n", encoding="utf-8")
    print(f"Verified snapshot {expected['fingerprint']} bytes={expected['snapshot_size_bytes']}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("postgres-image")
    sub.add_parser("clean")
    sub.add_parser("marker")
    sub.add_parser("fingerprint").add_argument("--platform", default="linux/amd64")
    for cmd in ("manifest", "validate"):
        p = sub.add_parser(cmd)
        p.add_argument("directory", type=Path)
        p.add_argument("pg_major", type=int)
    args = parser.parse_args()
    if args.command == "clean":
        print(clean_commit())
    elif args.command == "postgres-image":
        print(postgres_image())
    elif args.command == "marker":
        obj, digest = seed()
        print(f"{digest}  {obj}")
    elif args.command == "fingerprint":
        require(args.platform == "linux/amd64", f"snapshot not applicable: {args.platform}")
        print(fingerprint(ROOT, postgres_image(), args.platform))
    else:
        manifest(args.directory, args.pg_major, args.command == "manifest")


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, TypeError, tarfile.TarError, EOFError, subprocess.CalledProcessError) as error:
        sys.exit(f"Iceberg prebake: {error}")
