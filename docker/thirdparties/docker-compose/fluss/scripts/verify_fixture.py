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

"""Check the frozen lake and log boundaries without submitting Flink work on restore."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import signal
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[1]
REMOTE = "/doris/docker/thirdparties/docker-compose/fluss/data/remote"
DIRECTORIES = ("state/zk-data", "state/zk-datalog", "state/tablet", "state/minio", "remote")
CORE = ("zookeeper", "minio", "coordinator", "tablet-server")
BUILD = ("zookeeper-probe", "jobmanager", "taskmanager", "sql-client")
ROWS = {
    "log_basic": 3, "log_types": 3, "log_part": 4, "log_comma_part": 1, "log_empty": 0,
    "log_nested": 3, "log_time": 2, "part_types": 2, "part_ts": 1,
    "pk_basic": 3, "pk_types": 2, "pk_part": 3, "pk_nested": 2, "pk_empty": 0,
    "lake_log": 6, "lake_cold": 3, "lake_types": 2, "lake_part": 4, "lake_pk": 3,
    "lake_pk_comma": 2, "lake_pk_ltz": 2, "lake_pk_multi": 9, "lake_pk_part": 4,
    "lake_pk_cold": 3, "lake_nested": 2, "lake_empty": 0, "lake_part_int": 4,
    "lake_pk_part_int": 4, "big_log": 101000, "big_pk": 100495,
}
SUMS = {"big_log": 5100550500, "big_pk": 5049927468, "pk_basic": 7, "lake_pk": 9}
LAKE = [t for t in ROWS if t.startswith(("lake_", "big_")) and t != "lake_empty"]
PK = {t for t in ROWS if (t.startswith("pk_") or "_pk" in t) and t != "pk_empty"}
# Expected (live_partitions_or_None, bucket_count) per core table in ROWS.
CORE_BUCKETS = {
    "log_basic": (None, 3), "log_types": (None, 1), "log_part": (3, 2), "log_comma_part": (1, 1),
    "log_empty": (None, 2), "log_nested": (None, 1), "log_time": (None, 1), "part_types": (2, 2),
    "part_ts": (1, 1), "pk_basic": (None, 3), "pk_types": (None, 1), "pk_part": (2, 2),
    "pk_nested": (None, 1), "pk_empty": (None, 2), "lake_log": (None, 3), "lake_cold": (None, 1),
    "lake_types": (None, 1), "lake_part": (1, 1), "lake_pk": (None, 1), "lake_pk_comma": (None, 1),
    "lake_pk_ltz": (None, 1), "lake_pk_multi": (None, 3), "lake_pk_part": (2, 2), "lake_pk_cold": (None, 2),
    "lake_nested": (None, 1), "lake_empty": (None, 1), "lake_part_int": (2, 1), "lake_pk_part_int": (2, 2),
    "big_log": (None, 3), "big_pk": (None, 3),
}
MIN_WATERMARKS = sum((parts or 1) * buckets for parts, buckets in CORE_BUCKETS.values())


def require(ok, message):
    if not ok:
        raise ValueError(message)


def docker(*args, stdin=None, timeout=30):
    # Never include the input SQL, container environments or unfiltered logs in diagnostics.
    result = subprocess.run(["docker", *args], input=stdin, stdout=subprocess.PIPE,
                            stderr=subprocess.STDOUT if args[0] == "logs" else subprocess.PIPE,
                            timeout=timeout)
    if result.returncode:
        code = result.returncode
        if code == 70 or code >= 128 or code < 0:
            sys.exit(code if code > 0 else 128 - code)
        raise ValueError(f"docker {args[0]} failed (exit {code})")
    return result.stdout


def docker_run_ephemeral(*args, timeout=30):
    def handle_signal(signum, _frame):
        raise SystemExit(128 + signum)

    signals = [s for s in (signal.SIGINT, signal.SIGTERM, getattr(signal, "SIGHUP", None)) if s is not None]
    previous = {sig: signal.signal(sig, handle_signal) for sig in signals}
    try:
        with tempfile.TemporaryDirectory() as cid_dir:
            cid_file = Path(cid_dir) / "cid"
            failed = False
            try:
                return docker("run", "--rm", "--cidfile", str(cid_file), *args, timeout=timeout)
            except BaseException:
                failed = True
                raise
            finally:
                for sig in signals:
                    signal.signal(sig, signal.SIG_IGN)
                if cid_file.is_file():
                    cid = cid_file.read_text().strip()
                    if cid:
                        if failed:
                            try:
                                info = subprocess.run(
                                    ["docker", "inspect", "--format", "{{.State.Status}}|{{.State.Error}}", cid],
                                    stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True, timeout=15)
                                status = info.stdout.strip()
                                if info.returncode == 0 and status and status not in ("exited|", "removing|"):
                                    print(f"Removing leftover ephemeral container {cid[:12]} ({status})",
                                          file=sys.stderr)
                            except (OSError, subprocess.TimeoutExpired):
                                pass
                        try:
                            subprocess.run(["docker", "rm", "-fv", cid],
                                           stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=30)
                        except (OSError, subprocess.TimeoutExpired):
                            pass
    finally:
        for sig, handler in previous.items():
            signal.signal(sig, handler)


def service(name):
    return os.environ["CONTAINER_UID"] + "fluss-" + name


def check_services(export):
    names = [service(s) for s in CORE + (BUILD if export else ())]
    states = docker("inspect", "--format", "{{json .State}}", *names).splitlines()
    require(len(states) == len(names), "incomplete Fluss service list")
    for name, row in zip(names, states):
        state = json.loads(row)
        require(state["Running"] and not state["OOMKilled"] and state["Health"]["Status"] == "healthy",
                f"unhealthy Fluss service: {name}")
    for name in ("coordinator", "tablet-server"):
        log = docker("logs", service(name))
        require(not re.search(rb"\bFATAL\b|OutOfMemoryError|Retrying register after", log),
                f"fatal error or stale ZooKeeper registration: {name}")


def zk(commands):
    # ZooKeeper CLI can exit zero after an individual get failed. Never shift
    # the remaining replies by one if a znode is missing.
    output = docker("exec", "-i", service("zookeeper"), "zkCli.sh", "-server", "127.0.0.1:2181",
                    stdin=("\n".join(commands + ["quit"]) + "\n").encode())
    replies = [line for line in output.decode().splitlines()
               if line.startswith("{") or (line.startswith("[") and line.endswith("]") and
                                          not line.startswith("[zk:"))]
    require(len(replies) == len(commands), f"ZooKeeper returned {len(replies)}/{len(commands)} replies")
    return [json.loads(s) if s.startswith("{") else s[1:-1].split(", ") if s != "[]" else []
            for s in replies]


def watermarks(data):
    # The checkpoint starts with a format version and the number of entries.
    # Each entry is table [partition] bucket offset. File order may change.
    lines = (data / "state/tablet/high-watermark-checkpoint").read_text().splitlines()
    require(len(lines) >= 2 and lines[0] == "0" and re.fullmatch(r"[0-9]+", lines[1]),
            "invalid high-watermark checkpoint header")
    count = int(lines[1])
    require(count >= MIN_WATERMARKS and len(lines) == count + 2,
            f"expected at least {MIN_WATERMARKS} matching high watermarks, got {len(lines) - 2} (header {count})")
    marks = {}
    for line in lines[2:]:
        parts = list(map(int, line.split()))
        require(len(parts) in (3, 4) and min(parts) >= 0, "invalid checkpoint entry")
        key = tuple(parts[:-1])
        require(key not in marks, "duplicate checkpoint entry")
        marks[key] = parts[-1]
    return marks


def bucket_path(key):
    owner = f"tables/{key[0]}" if len(key) == 2 else f"partitions/{key[1]}"
    return f"/fluss/tabletservers/{owner}/buckets/{key[-1]}"


def remote_file(data, path):
    require(path.startswith(REMOTE + "/") and str(Path(path)) == path and ".." not in path.split("/"),
            "snapshot references a different remote root")
    file = data / "remote" / path[len(REMOTE) + 1:]
    require(file.is_file() and not file.is_symlink(), f"missing remote file: {file.name}")
    return file


def kv_snapshots(data):
    snapshots = {}
    for path in sorted((data / "remote/kv/fluss_test").glob("**/_METADATA")):
        meta = json.loads(path.read_bytes())
        key = (meta["table_id"],)
        if meta.get("partition_id", -1) >= 0:
            key += (meta["partition_id"],)
        key += (meta["bucket_id"],)
        require(remote_file(data, meta["snapshot_location"] + "/_METADATA") == path,
                "KV snapshot location mismatch")
        for kind in ("shared_file_handles", "private_file_handles"):
            for item in meta["kv_snapshot_handle"][kind]:
                file = item["kv_file_handle"]
                require(remote_file(data, file["path"]).stat().st_size == file["size"],
                        "invalid KV snapshot file size")
        snapshots[bucket_path(key) + "/snapshots/" + str(meta["snapshot_id"])] = (key, path, meta["log_offset"])
    require(snapshots, "no KV snapshots")
    return snapshots


def check_metadata(data):
    root = "/fluss/metadata/databases/fluss_test/tables"
    active, tablet, names, *rows = zk([
        "get /fluss/coordinators/active", "get /fluss/tabletservers/ids/0", "ls " + root,
        *[f"get {root}/{name}" for name in ROWS],
    ])
    for server, role in [(active, "COORDINATOR"), (tablet, "TABLET")]:
        port = os.environ[f"DOCKER_FLUSS_{role}_EXTERNAL_PORT"]
        require(server["listeners"] == f"FLUSS://{os.environ['FLUSS_HOST_IP']}:{port}",
                f"stale {role} registration")
    require(set(ROWS) <= set(names), f"missing Fluss tables: {sorted(set(ROWS) - set(names))}")
    ids = {}
    for name, row in zip(ROWS, rows):
        require(row["properties"]["table.log.ttl"] == "0ms" and row["remote_data_dir"] == REMOTE,
                f"invalid retention or remote root: {name}")
        ids[name] = row["table_id"]
    require(len(set(ids.values())) == len(ROWS), "duplicate table IDs")

    marks = watermarks(data)
    for name, (parts, buckets) in CORE_BUCKETS.items():
        tid = ids[name]
        if parts is None:
            require(all((tid, bucket) in marks for bucket in range(buckets)),
                    f"missing table watermarks: {name}")
        else:
            part_ids = {key[1] for key in marks if len(key) == 3 and key[0] == tid}
            require(len(part_ids) >= parts and
                    all((tid, pid, bucket) in marks for pid in part_ids for bucket in range(buckets)),
                    f"missing partition watermarks: {name}")
    kv = kv_snapshots(data)
    commands = [f"get /fluss/tabletservers/tables/{ids[name]}/laketable" for name in LAKE]
    commands += [f"ls {root}/{name}/partitions" for name in ("lake_part", "lake_pk_part")]
    commands += [f"get {bucket_path(key)}/leader_isr" for key in marks]
    commands += ["get " + path for path in kv]
    replies = iter(zk(commands))
    lake = {}
    for name in LAKE:
        timeline = next(replies)["lake_snapshots"]
        readable = [s for s in timeline if s.get("readable_offsets")]
        require(readable, f"no readable lake snapshot: {name}")
        snapshot = readable[-1]
        for field in ("tiered_offsets", "readable_offsets"):
            require(remote_file(data, snapshot[field]).stat().st_size, f"empty offsets: {name}")
        lake[name] = snapshot["snapshot_id"]
    require(next(replies) == ["20260101"] and sorted(next(replies)) == ["20260101", "20260103"],
            "unexpected live partitions after tiering")
    for key in marks:
        row = next(replies)
        require(row["leader"] == 0 and row["isr"] == [0], f"invalid leader or ISR: {key}")
    committed = set()
    for path, (key, file, offset) in kv.items():
        row = next(replies)
        require(remote_file(data, row["metadata_path"]) == file and
                row["snapshot_id"] == int(path.rsplit("/", 1)[1]) and
                0 <= row["log_offset"] == offset <= marks[key], f"invalid KV boundary: {key}")
        committed.add(key[0])
    require({ids[name] for name in PK} <= committed, "missing committed KV snapshots")
    print(f"Fluss: {len(names)} tables, {len(lake)} readable lake snapshots, {len(committed)} PK tables, "
          f"{len(kv)} KV snapshots, {len(marks)}/{len(marks)} leaders and ISR, current endpoints")
    return lake, marks, len(kv)


def check_objects(lake):
    def mc(*args):
        return docker("exec", service("minio"), "mc", *args)

    prefix = "lake/fluss-lake/wh/"
    entries = [json.loads(line) for line in mc("ls", "--recursive", "--json", prefix).splitlines()]
    objects = {o["key"]: [o["size"], o["etag"]] for o in entries if o["type"] == "file"}
    require(objects, "no MinIO objects found")
    for name, sid in lake.items():
        key = f"fluss_test.db/{name}/snapshot/snapshot-{sid}"
        require(key in objects and objects[key][0] > 0, f"missing Paimon snapshot: {name}")
    samples = {}
    for table in ("big_log", "big_pk", "lake_pk"):
        keys = sorted(k for k in objects if k.startswith(f"fluss_test.db/{table}/")
                      and "/data-" in k and k.endswith(".parquet"))
        require(keys, f"no data for {table}")
        key = keys[0]
        raw = mc("cat", prefix + key)
        require(len(raw) == objects[key][0] and raw[:4] == raw[-4:] == b"PAR1",
                f"invalid parquet sample: {table}")
        samples[key] = hashlib.sha256(raw).hexdigest()
    print(f"MinIO: {len(objects)} objects, {len(samples)} Parquet SHA-256 samples")
    return {"objects": objects, "samples": samples}


def verify_sql(lake):
    # Keep credentials inside the existing SQL client. Never print its SQL transcript.
    sql = (ROOT / "sql/lake-readable-counts.sql").read_text() + """
SET 'parallelism.default' = '2';
CREATE CATALOG fixture WITH ('type'='fluss', 'bootstrap.servers'='__BOOTSTRAP__',
  'paimon.s3.access-key'='__FLUSS_LAKE_S3_ACCESS_KEY__',
  'paimon.s3.secret-key'='__FLUSS_LAKE_S3_SECRET_KEY__');
USE CATALOG fixture;
USE fluss_test;
"""
    queries, expected = [], {}
    for table, count in ROWS.items():
        suffix = ""
        expected[table] = str(count)
        if table in SUMS:
            suffix = ", '/', CAST(SUM(CAST(id AS BIGINT)) AS STRING)"
            expected[table] += f"/{SUMS[table]}"
        queries.append(f"SELECT CONCAT('ROWS:{table}=', CAST(COUNT(*) AS STRING){suffix}) "
                       f"AS marker FROM {table}")
    # Fluss can merge a stale lake with newer log records. Read the updated
    # keys directly from the snapshots advertised to lake-only consumers.
    updates = {"lake_pk": (2, "lp2-lake"), "lake_pk_multi": (5, "m5-lake")}
    for table, (key, _) in updates.items():
        sid = str(lake[table])
        require(re.fullmatch(r"[1-9][0-9]*", sid), f"invalid readable snapshot ID: {table}")
        queries.append(f"SELECT CONCAT('LAKE:{table}=', name) AS marker "
                       f"FROM paimon_catalog.fluss_test.{table} /*+ OPTIONS('scan.snapshot-id'='{sid}') */ "
                       f"WHERE id = {key}")
    sql += "\nUNION ALL\n".join(queries) + ";\n"
    output = docker("exec", "-i", "--user", "9999:9999", service("sql-client"), "bash", "-ec", """
        file=$(mktemp --suffix=.sql)
        trap 'rm -f "$file"' EXIT
        sed -e "s/__BOOTSTRAP__/$FLUSS_BOOTSTRAP_SERVERS/g" \
            -e "s|__FLUSS_PAIMON_WAREHOUSE__|$FLUSS_PAIMON_WAREHOUSE|g" \
            -e "s|__FLUSS_LAKE_S3_ENDPOINT__|$FLUSS_LAKE_S3_ENDPOINT|g" \
            -e "s|__FLUSS_LAKE_S3_ACCESS_KEY__|$FLUSS_LAKE_S3_ACCESS_KEY|g" \
            -e "s|__FLUSS_LAKE_S3_SECRET_KEY__|$FLUSS_LAKE_S3_SECRET_KEY|g" >"$file"
        /opt/flink/bin/sql-client.sh -f "$file"
    """, stdin=sql.encode(), timeout=240).decode()
    results = re.findall(r"^\|\s*ROWS:(\w+)=([0-9/]+)\s*\|$", output, re.M)
    require("[ERROR]" not in output and len(results) == len(ROWS) and dict(results) == expected,
            f"unexpected Flink results: {dict(results)}")
    values = re.findall(r"^\|\s*LAKE:(\w+)=(.*?)\s*\|$", output, re.M)
    require(sorted(values) == sorted((t, value) for t, (_, value) in updates.items()),
            "missing or stale Paimon updates in readable snapshots")
    print("Verified readable Paimon updates:", " ".join(f"{k}={v}" for k, v in sorted(values)))
    print(f"Verified {len(results)} SQL counts:", " ".join(f"{k}={v}" for k, v in sorted(results)))
    jobs = docker("exec", service("jobmanager"), "curl", "-fsS", "http://localhost:8081/jobs/overview")
    require(all(j["state"] in ("CANCELED", "FINISHED") for j in json.loads(jobs)["jobs"]),
            "unfinished or failed Flink job")
    print("No live tiering job")


def physical(data):
    # Read subordinate-UID files inside the rootless daemon's user namespace.
    for folder in DIRECTORIES:
        require((data / folder).is_dir() and not (data / folder).is_symlink(), f"missing {folder}")
    tablet = data / "state/tablet"
    require((tablet / ".fluss_cleanshutdown").is_file(), "unclean tablet storage")
    watermarks(data)
    require((tablet / "recovery-point-offset-checkpoint").read_bytes() ==
            (tablet / "high-watermark-checkpoint").read_bytes(), "checkpoint mismatch")
    kv_snapshots(data)
    return docker_run_ephemeral("--network", "none", "--security-opt", "no-new-privileges",
                                "--mount", f"type=bind,source={data},target=/fixture,readonly",
                                "alpine:3.20", "sh", "-eo", "pipefail", "-c", """
        cd /fixture
        test -s state/zk-data/myid
        test -d state/minio/fluss-lake
        test -d state/zk-datalog/version-2
        find state remote -type f -exec sha256sum {} + | LC_ALL=C sort | sha256sum
    """).decode().split()[0]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode", choices=("export", "restore"), required=True)
    parser.add_argument("--offline", type=Path, help="Check stopped data before startup")
    args = parser.parse_args()
    export = args.mode == "export"
    data = args.offline or ROOT / "data"
    receipt = data / "receipt.json"
    if args.offline:
        expected = json.loads(receipt.read_bytes())
        digest = physical(data)
        if export:
            expected["files"] = digest
            receipt.write_text(json.dumps(expected, sort_keys=True))
        else:
            require(expected["files"] == digest, "offline file inventory mismatch")
        print("Verified clean shutdown, matching checkpoints and physical file inventory")
        return

    check_services(export)
    lake, marks, kv_count = check_metadata(data)
    if export:
        verify_sql(lake)
    actual = check_objects(lake)
    # The immutable fixture stops writing before export. Check every reader-visible
    # file after startup too, including small offset files and shared SSTs.
    remote = data / "remote"
    paths = sorted(p for p in remote.rglob("*") if p.is_file())
    checksum = hashlib.sha256()
    for path in paths:
        checksum.update(str(path.relative_to(remote)).encode() + b"\0" + hashlib.sha256(path.read_bytes()).digest())
    actual.update(lake=lake, kv_count=kv_count, remote=checksum.hexdigest(),
                  watermarks=[list(k) + [v] for k, v in sorted(marks.items())])
    if export:
        receipt.write_text(json.dumps(actual, sort_keys=True))
    else:
        expected = json.loads(receipt.read_bytes())
        for key, value in actual.items():
            require(expected[key] == value, f"restored {key} differ from export")
    print(f"Fluss {args.mode} verification passed")


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, KeyError, TypeError, IndexError, subprocess.TimeoutExpired) as exc:
        sys.exit(f"Fluss verification failed: {exc}")
