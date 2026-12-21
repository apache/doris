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

"""Replace only the generated directory of each Hive archive under prepare.lock."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import gzip
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tarfile
import tempfile

ROOT = Path(__file__).resolve().parent
# These destinations have no adjacent tracked archive. Other data directories
# are managed only when the matching data.tar.gz is tracked.
OSS_TARGETS = {
    "tpch1.db", "tvf_data", "data/tvf/test_tvf/tvf", "data/tvf/test_hdfs_tvf_compression/test_data",
    "data/multi_catalog/test_complex_types/data", "data/multi_catalog/test_compress_partitioned/data",
    "data/multi_catalog/test_wide_table/data", "data/multi_catalog/logs1_parquet/data",
}


def check_targets(targets):
    for path in targets:
        if ROOT not in path.parents or path.resolve() != path or (path.exists() and not path.is_dir()):
            raise ValueError(f"expected a real fixture directory: {path}")
    # The source package used by CI has no index. In a checkout, even an
    # ignored directory can contain tracked files added with git add -f.
    # Scope discovery to the fixture, standalone thirdparties checkout or
    # Doris checkout. A system temp directory may itself contain a .git.
    roots = [ROOT, ROOT.parent, ROOT.parents[2]]
    if ROOT.parents[2].name == "thirdparties" and ROOT.parents[3].name == "docker":
        roots.append(ROOT.parents[4])
    if os.environ.get("GIT_DIR") or any((p / ".git").exists() for p in roots):
        files = subprocess.check_output(
            ["git", "--literal-pathspecs", "ls-files", "-z", "--",
             *(str(p.relative_to(ROOT)) for p in targets)], cwd=ROOT)
        if files:
            first = os.fsdecode(files.split(b"\0", 1)[0])
            raise ValueError(f"refusing to replace tracked file: {first}")


def unpack_local(archive, stage):
    # Do not let a member determine what gets removed or create links for a
    # later member to follow. Read through the gzip trailer before publishing.
    with gzip.open(archive, "rb") as stream, tarfile.open(fileobj=stream, mode="r|") as tar:
        for member in tar:
            name = Path(member.name)
            if (not name.parts or name.parts[0] != "data" or ".." in name.parts
                    or not (member.isdir() or member.isfile())):
                raise ValueError(f"invalid member in {archive}: {member.name}")
            path = stage / name
            if member.isdir():
                path.mkdir(parents=True, exist_ok=True)
            else:
                path.parent.mkdir(parents=True, exist_ok=True)
                with tar.extractfile(member) as src, path.open("xb") as dst:
                    shutil.copyfileobj(src, dst)
        while stream.read(1024 * 1024):
            pass


def replace_archive(archive, target, *, local):
    stage = Path(tempfile.mkdtemp(dir=target.parent, prefix=".hive-extract-"))
    backup = stage / "previous"
    try:
        if local:
            unpack_local(archive, stage)
        else:
            # Large OSS inputs have already been checked against the pinned SHA-256.
            subprocess.run(["tar", "-xzf", str(archive), "-C", str(stage)], check=True)
        new = stage / target.name
        if new.is_symlink() or not new.is_dir() or not any(new.iterdir()):
            raise ValueError(f"missing or empty {target.name} in {archive}")
        if target.exists():
            target.rename(backup)
        try:
            new.rename(target)
        except BaseException:
            if backup.exists():
                backup.rename(target)
            raise
        if backup.exists():
            shutil.rmtree(backup)
    finally:
        # If rollback itself failed, preserve the backup for recovery.
        if not backup.exists():
            shutil.rmtree(stage)


def prepare_local(archive):
    replace_archive(archive, archive.with_name("data"), local=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--jobs", type=int, default=4)
    parser.add_argument("--target", type=Path, help="Directory for a verified OSS archive")
    parser.add_argument("archives", type=Path, nargs="+")
    args = parser.parse_args()
    if args.target is not None:
        archive, = args.archives
        if args.target.relative_to(ROOT).as_posix() not in OSS_TARGETS:
            raise ValueError(f"unknown OSS archive target: {args.target}")
        check_targets([args.target])
        replace_archive(archive, args.target, local=False)
    else:
        for archive in args.archives:
            relative = archive.relative_to(ROOT)
            if archive.is_symlink() or len(relative.parts) != 4 or not relative.match("data/*/*/data.tar.gz"):
                raise ValueError(f"invalid local archive: {archive}")
        check_targets([a.with_name("data") for a in args.archives])
        with ThreadPoolExecutor(max_workers=args.jobs) as pool:
            list(pool.map(prepare_local, args.archives))


if __name__ == "__main__":
    try:
        main()
    except (OSError, EOFError, ValueError, tarfile.TarError, subprocess.CalledProcessError) as error:
        sys.exit(f"Hive fixture preparation failed: {error}")
