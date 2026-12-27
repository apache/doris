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

"""Version-specific source fingerprints and physical Hive snapshot metadata."""
import argparse
import datetime
import importlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT.parents[1]))
common = importlib.import_module("prebake-common")
from scripts.fixture_archives import OSS_TARGETS
require = common.require
SNAPSHOT_FORMAT = 1
BUILDER_REVISION = 1
VERSIONS = ("hive2", "hive3")
FIXED = ("fixture-jars.manifest", "hadoop-hive.env.tpl", "scripts/bin/hadoop", "scripts/bin/hive",
         "scripts/bootstrap/bootstrap-groups.sh", "scripts/fixture-lib.sh", "scripts/fixture_archives.py",
         "scripts/hive-common-lib.sh", "scripts/hive-module-lib.sh", "scripts/init-hive-baseline.sh",
         "scripts/prepare-hive-data.sh", "scripts/prepare-hive-runtime.sh",
         "scripts/refresh-hive-modules.sh", "scripts/start-hive-metastore.sh",
         "scripts/start-hive-server.sh", "scripts/create_view_scripts/create_view.hql",
         "scripts/create_preinstalled_scripts/employees.csv")
TREES = ("scripts/preinstalled_data", "scripts/paimon1")
ARCHIVES = "fixture-archives.manifest"


def git(*args):
    return subprocess.check_output(["git", *args], cwd=ROOT, stderr=subprocess.DEVNULL)


def lines(path):
    return [line.strip() for line in (ROOT / path).read_text().splitlines()
            if line.strip() and not line.lstrip().startswith("#")]


ARCHIVE_PREFIX = "regression/datalake/pipeline_data/"


def archive_target(obj):
    require(obj.startswith(ARCHIVE_PREFIX) and obj.endswith(".tar.gz"),
            f"unexpected Hive archive path: {obj}")
    rel = obj[len(ARCHIVE_PREFIX):-7]
    for candidate in (rel, f"data/{rel}", f"data/tvf/{rel}",
                      "data/tvf/test_tvf/tvf" if rel == "test_tvf/data" else None):
        if candidate in OSS_TARGETS:
            return candidate
    raise ValueError(f"unknown Hive fixture archive target: {obj}")


def inputs(version, *, exporting=False):
    # A packaged runner has no .git directory. Use the same closed set of
    # source paths there and check membership against the index on export.
    n = version[-1]
    names = set(FIXED) | {f"hive-{n}x.yaml.tpl", f"hadoop-hive-{n}x.env.tpl"}
    for tree in TREES:
        require((ROOT / tree).is_dir(), f"missing fixture tree: {tree}")
        names.update(p.relative_to(ROOT).as_posix() for p in (ROOT / tree).rglob("*") if p.is_file())
    other = "hive3" if version == "hive2" else "hive2"
    excluded = set()
    for path in (ROOT / "scripts/bootstrap").glob(f"{other}_only.*.list"):
        excluded.update(lines(path.relative_to(ROOT)))
    for pattern in ("scripts/auxlib/*.tar.gz", "scripts/create_external_paimon_scripts/*.hql",
                    "scripts/bootstrap/*.list", "scripts/create_preinstalled_scripts/*.hql",
                    "scripts/data/*/*/run.sh", "scripts/data/*/*/*.hql", "scripts/data/*/*/data.tar.gz"):
        for path in ROOT.glob(pattern):
            if version == "hive2" and path.parent.name == "create_external_paimon_scripts":
                continue
            name = path.relative_to(ROOT).as_posix()
            relative = path.relative_to(ROOT / "scripts")
            if relative.as_posix() not in excluded and relative.with_name("run.sh").as_posix() not in excluded:
                names.add(name)
    # The build agent may unpack the Git source bundle without its index.
    # In a checkout an additional, untracked HQL file is never an input.
    checkout = any((p / ".git").exists() for p in (ROOT.parents[1], ROOT.parents[3]))
    if exporting or checkout or os.environ.get("GIT_DIR"):
        tracked = set(git("ls-files", "-z", "--", ".").decode().split("\0"))
        if exporting:
            require(names | {ARCHIVES} <= tracked, "untracked snapshot inputs or missing Git index")
        elif "prebake.py" in tracked:
            names.intersection_update(tracked)
    archives = []
    seen_targets = set()
    for entry in lines(ARCHIVES):
        obj, digest = entry.split()
        target = archive_target(obj)
        require(target not in seen_targets, f"duplicate Hive fixture archive: {target}")
        seen_targets.add(target)
        if target in excluded:
            continue
        require(re.fullmatch(common.HEX, digest), "invalid fixture archive digest")
        archives.append(entry)
    expected_targets = OSS_TARGETS - excluded
    require(expected_targets and (seen_targets - excluded) == expected_targets,
            "unexpected Hive fixture archives")
    return common.ordered(names), common.ordered(archives)


def identity(version):
    n = version[-1]
    template = (ROOT / f"hive-{n}x.yaml.tpl").read_text()
    images = re.findall(r"^    image: (\S+)$", template, re.M)
    require(len(images) == 5 and all(re.fullmatch(r"[^@]+@sha256:" + common.HEX, x) for x in images),
            "all five Hive services must use pinned images")
    settings = (ROOT / f"hive-{n}x_settings.env").read_text()

    def setting(key, default=""):
        match = re.search(rf'^export {key}="?([^" \n]+)', settings, re.M)
        return os.environ.get(key, match[1] if match else default)

    groups = f"common,{version}_only"
    require(os.environ.get("HIVE_BOOTSTRAP_GROUPS", groups) == groups, "unexpected Hive bootstrap groups")
    alias = os.environ.get("HIVE_HOST_ALIAS", "localhost")
    require(alias == "localhost", "snapshot requires HIVE_HOST_ALIAS=localhost")
    port = setting("FS_PORT")
    require(port.isdecimal() and 0 < int(port) < 65536, "invalid Hive FS_PORT")
    files, archives = inputs(version)
    fields = {"component": version, "platform": "linux/amd64", "images": images,
              "schema_version": SNAPSHOT_FORMAT, "builder_revision": BUILDER_REVISION,
              "fs_port": port, "host_alias": alias, "groups": groups,
              "paimon_hms": setting("enablePaimonHms", "false")}
    digest = common.file_hash(ROOT, files)
    fields["fingerprint"] = common.hash_fields(digest, [("archives", "\n".join(archives)),
                                                       *sorted(fields.items())])
    return fields


def clean(version):
    files, _ = inputs(version, exporting=True)
    # git ls-files --others includes ignored files. Permit only directories
    # regenerated by preparation, never an extra script or a new input tree.
    managed = {"scripts/" + path for path in OSS_TARGETS}
    managed.update(str(Path(name).with_name("data")) for name in files
                   if name.startswith("scripts/data/") and name.endswith("/data.tar.gz"))
    for name in git("ls-files", "-z", "--others", "--directory", "--", "scripts/data").decode().split("\0"):
        if name:
            require(name.rstrip("/") in managed and (ROOT / name).is_dir() and not (ROOT / name).is_symlink(),
                    f"unmanaged Hive fixture: {name}")
    selected = set(files) | {ARCHIVES}
    require(not git("diff", "--name-only", "--diff-filter=D", "HEAD", "--", "scripts/data", *TREES),
            "commit removed Hive inputs before export")
    require(not git("diff", "--name-only", "HEAD", "--", *sorted(selected)), "commit Hive inputs before export")
    return git("rev-parse", "HEAD").decode().strip()


def manifest(args):
    path = args.directory / "manifest.json"
    archive = args.directory / "snapshot.tar.gz"
    fields = identity(args.version)
    fields.update(postgres_major=args.major, postgres_owner=args.owner)
    if args.command == "manifest":
        require(archive.is_file() and not archive.is_symlink(), "missing snapshot")
        fields.update(snapshot_size_bytes=archive.stat().st_size,
                      snapshot_sha256=common.sha256(archive).hex(), source_commit=clean(args.version),
                      created_at=datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"))
        path.write_text(json.dumps(fields, sort_keys=True, indent=2) + "\n")
    else:
        require(path.is_file() and not path.is_symlink() and path.stat().st_size < 65536, "invalid manifest")
        data = json.loads(path.read_text())
        size = data.get("snapshot_size_bytes") if isinstance(data, dict) else None
        require(type(size) is int and size > 0, "invalid snapshot size")
        common.validate_manifest(data, dict(fields, snapshot_size_bytes=size))
        print(size, data["snapshot_sha256"])


def audit():
    # The query sends JSON rows over stdin. Report only field names and counts.
    counts = {}
    uid = os.environ.get("CONTAINER_UID", "")
    hosts = set(subprocess.check_output(["hostname", "-I"], text=True).split())
    hosts.add(str(ROOT.parents[3]))
    if uid:
        hosts.add(uid)
    for line in sys.stdin:
        source, key, value = json.loads(line)
        if not value:
            continue
        counts[source] = counts.get(source, 0) + 1
        require(not any(h in value for h in hosts), f"producer identity in {source}")
        require(not re.search(r"(?i)(password|secret[._-]?key|access[._-]?key|credential|token)", key or "")
                and not re.search(r"(?i)://[^/\s]+@|(?:password|secret|token|access[._-]?key)\s*=", value),
                f"credential-bearing metadata in {source}")
        if source in ("DBS", "SDS") and value.startswith("hdfs://"):
            require(value.startswith(f"hdfs://localhost:{os.environ['FS_PORT']}/"), f"nonportable HDFS URI in {source}")
    for name in ("DBS", "SDS", "TABLE_PARAMS", "SERDE_PARAMS", "VIEWS"):
        require(counts.get(name), f"empty audit: {name}")
    print("HMS_AUDIT", json.dumps(counts, sort_keys=True))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("fingerprint", "clean", "manifest", "validate", "audit", "postgres-image"))
    parser.add_argument("version", choices=VERSIONS)
    parser.add_argument("directory", type=Path, nargs="?")
    parser.add_argument("major", nargs="?")
    parser.add_argument("owner", nargs="?")
    args = parser.parse_args()
    if args.command == "fingerprint":
        print(identity(args.version)["fingerprint"])
    elif args.command == "postgres-image":
        print(identity(args.version)["images"][-1])
    elif args.command == "clean":
        print(clean(args.version))
    elif args.command == "audit":
        audit()
    else:
        require(args.directory and args.owner and args.major, "missing manifest arguments")
        manifest(args)


if __name__ == "__main__":
    try:
        main()
    except (ValueError, OSError, TypeError, subprocess.CalledProcessError) as error:
        sys.exit(f"Hive snapshot: {error}")
