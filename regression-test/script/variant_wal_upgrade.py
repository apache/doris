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

"""Run a VARIANT WAL upgrade test with local Doris packages and an isolated runtime."""

import argparse
import hashlib
import json
from pathlib import Path
import re
import shutil
import subprocess
import time
from urllib import request


DB = "variant_wal_upgrade"
TABLE = "values_after_upgrade"
LOAD_ERROR = "LoadBlockQueue._finish_group_commit_load.load_error"
REPLAY_STOP = "WalTable.replay_wals.stop"
BE_STATE = ("storage", "wal")
HTTP = request.build_opener(request.ProxyHandler({}))
OLD_ROWS = """(1, '{"hot":1,"deep":{"old":"c1"},"arr":[1,null,2]}', 1001),
              (2, '{"hot":2,"deep":{"old":"c2"},"arr":[]}', 1002),
              (3, NULL, 1003)"""
PENDING_ROWS = """(11, '{"hot":11,"deep":{"rare":"w11"},"arr":[4,5]}', 2011),
                  (12, '{"hot":12,"other":true}', 2012),
                  (13, 'null', 2013),
                  (14, '{}', 2014)"""
# Use a typed JSON value so the original FE can plan writes on both Variant implementations.
NEW_ROWS = """(21, CAST('{"hot":21,"deep":{"rare":"n21"},"arr":[6,7]}' AS JSON), 3021),
              (22, CAST('{"hot":22,"other":0}' AS JSON), 3022)"""


# The committed rows come from the old cluster. Specify the replay and new writes
# separately because the V2 decoder can give deferred JSON different types.
PENDING_V2_ROWS = [
    [11, 0, '{"arr":[4,5],"deep":{"rare":"w11"},"hot":11}', "11", "NULL", "w11", 2011],
    [12, 0, '{"hot":12,"other":true}', "12", "NULL", "NULL", 2012],
    # V2 Block JSON null is stored as an empty root object by the segment writer.
    [13, 0, '{}', "NULL", "NULL", "NULL", 2013],
    [14, 0, '{}', "NULL", "NULL", "NULL", 2014],
]
EMPTY_STRING_ROW = "(15, '', 2015)"
EMPTY_STRING_V2_ROW = [15, 0, '{}', "NULL", "NULL", "NULL", 2015]
NEW_V2_ROWS = [
    [21, 0, '{"arr":[6,7],"deep":{"rare":"n21"},"hot":21}', "21", "NULL", "n21", 3021],
    [22, 0, '{"hot":22,"other":0}', "22", "NULL", "NULL", 3022],
]

def run(*args, capture=False, timeout=None):
    result = subprocess.run(args, text=True, capture_output=capture, timeout=timeout)
    if result.returncode:
        if capture:
            print(result.stderr, flush=True)
        result.check_returncode()
    return result.stdout if capture else None


def wait_for(description, probe, timeout=90):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        try:
            result = probe()
            if result:
                return result
        except (OSError, subprocess.SubprocessError, ValueError) as error:
            last = error
        time.sleep(1)
    raise AssertionError(f"Timed out waiting for {description}. Last error: {last}")


def copy_tree(source, dest, skip=()):
    dest.mkdir(parents=True, exist_ok=True)
    for entry in source.iterdir():
        if entry.name not in skip:
            run("cp", "-a", "--reflink=auto", entry, dest)


def copy_package(source, dest, kind):
    # Each case gets private configuration, logs, PID files and storage.
    copy_tree(source, dest, ("conf", "bin", "doris-meta", "storage", "wal", "log", "minidump"))
    # Config and PID files must remain private even when the input package uses symlinks.
    shutil.copytree(source / "conf", dest / "conf")
    shutil.copytree(source / "bin", dest / "bin", ignore=shutil.ignore_patterns("*.pid"))
    (dest / "log").mkdir()


def set_config(path, settings):
    managed = re.compile(r"^\s*(" + "|".join(settings) + r")\s*=")
    lines = [line for line in path.read_text().splitlines() if not managed.match(line)]
    lines.extend(f"{key} = {value}" for key, value in settings.items())
    path.write_text("\n".join(lines) + "\n")


def set_process_paths(root, kind):
    # Package start/stop scripts evaluate uppercase settings in the shell.
    if not re.fullmatch(r"[A-Za-z0-9_./+-]+", str(root.resolve())):
        raise ValueError(f"Runtime path contains characters unsupported by the startup scripts: {root}")
    set_config(root / kind / "conf" / f"{kind}.conf", {
        "PID_DIR": root / kind / "bin", "LOG_DIR": root / kind / "log"})


def get_config(path, key):
    for line in path.read_text().splitlines():
        if re.match(rf"^\s*{key}\s*=", line):
            return line.split("=", 1)[1].strip()
    raise ValueError(f"Missing {key} in {path}")


def digest(path):
    with path.open("rb") as data:
        return hashlib.file_digest(data, "sha256").hexdigest()


def snapshot_files(root, paths):
    return {str(path.relative_to(root)): digest(path) for path in paths}


class Cluster:
    def __init__(self, args, root):
        self.args = args
        self.root = root
        self.fe_conf = root / "fe/conf/fe.conf"
        self.be_conf = root / "be/conf/be.conf"

    def helper(self, command, *args, timeout=200):
        run(self.args.helper, command, "--repo", self.args.old_repo, "--output-root", self.root,
            *args, timeout=timeout)

    def configure_paths(self):
        for kind in ("fe", "be"):
            set_process_paths(self.root, kind)
        set_config(self.fe_conf, {"meta_dir": self.root / "fe/doris-meta"})
        set_config(self.be_conf, {
            "storage_root_path": self.root / "be/storage",
            "group_commit_wal_path": self.root / "be/wal",
            "enable_debug_points": "true",
        })
        for path in (self.root / "fe/doris-meta", self.root / "be/storage", self.root / "be/wal"):
            path.mkdir(exist_ok=True)

    def start(self):
        # The helper separately waits for FE, BE HTTP and backend registration.
        self.helper("start", "--backend-host", self.args.host, "--timeout", str(self.args.start_timeout),
                    timeout=3 * self.args.start_timeout + 60)
        wait_for("BE disk report", self.backend_disks_reported)

    def backend_disks_reported(self):
        rows = self.sql("SHOW BACKENDS", headers=True).splitlines()
        headers = rows[0].split("\t") if rows else []
        for row in rows[1:]:
            backend = dict(zip(headers, row.split("\t")))
            capacity = backend.get("TotalCapacity", "").split()
            if backend.get("Alive") == "true" and capacity and float(capacity[0]) > 0:
                return True
        return False

    def stop(self):
        self.helper("stop")

    def sql(self, statement, headers=False):
        port = get_config(self.fe_conf, "query_port")
        command = ["mysql", "--protocol=TCP", "-h127.0.0.1", "-P", port, "-uroot",
                   "--connect-timeout=5", "--batch", "--raw"]
        if not headers:
            command.append("--skip-column-names")
        return run(*command, "-e", statement, capture=True, timeout=45).strip()

    def be_http(self, endpoint, method="GET"):
        port = get_config(self.be_conf, "webserver_port")
        req = request.Request(f"http://127.0.0.1:{port}{endpoint}", method=method)
        with HTTP.open(req, timeout=15) as response:
            return response.read().decode()

    def debug(self, point):
        self.be_http(f"/api/debug_point/add/{point}", "POST")

    def rows(self, column="v"):
        data = self.sql(f"""SELECT k, {column} IS NULL, CAST({column} AS STRING), CAST({column}['hot'] AS INT),
                             CAST({column}['deep']['old'] AS STRING), CAST({column}['deep']['rare'] AS STRING),
                             tail FROM {DB}.{TABLE} ORDER BY k""")
        result = []
        for line in data.splitlines():
            key, is_null, raw, hot, old, rare, tail = line.split("\t")
            if raw == "":
                # CAST returns the contents of a Variant string without JSON quotes.
                raw = '""'
            elif raw != "NULL":
                raw = json.dumps(json.loads(raw), sort_keys=True, separators=(",", ":"))
            result.append([int(key), int(is_null), raw, hot, old, rare, int(tail)])
        return result

    def pending_wals(self):
        return sorted(path for path in (self.root / "be/wal").glob("*/*/*")
                      if path.is_file() and path.stat().st_size > 0)

    def matching_log_lines(self, pattern):
        lines = []
        for path in (self.root / "be/log").glob("be.WARNING*"):
            if not path.is_symlink():
                lines.extend(line for line in path.read_text(errors="replace").splitlines()
                             if pattern in line)
        return lines

    def running_be_digest(self):
        pid = int((self.root / "be/bin/be.pid").read_text())
        return digest(Path(f"/proc/{pid}/exe"))

    def tablet(self):
        result = self.sql(f"SHOW TABLETS FROM {DB}.{TABLE}", headers=True).splitlines()
        assert len(result) == 2, result
        return dict(zip(result[0].split("\t"), result[1].split("\t")))["TabletId"]


def create_table(cluster, layout):
    variant_properties = {
        "sparse": '"variant_max_subcolumns_count"="1"',
        "bucket-sparse": ('"variant_max_subcolumns_count"="1", '
                          '"variant_sparse_hash_shard_count"="3"'),
        "doc": ('"variant_enable_doc_mode"="true", "variant_doc_hash_shard_count"="3", '
                '"variant_doc_materialization_min_rows"="1000"'),
    }[layout]
    cluster.sql(f"""CREATE TABLE {DB}.{TABLE} (
      k INT NOT NULL, v VARIANT<PROPERTIES({variant_properties})>,
      tail BIGINT NOT NULL
    ) DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1
    PROPERTIES("replication_num"="1", "disable_auto_compaction"="true",
               "group_commit_interval_ms"="1000")""")


def seed(args):
    root = args.state / "seed"
    root.mkdir(parents=True)
    old_output = args.old_repo / "output"
    for kind in ("fe", "be"):
        copy_package(old_output / kind, root / kind, kind)
    cluster = Cluster(args, root)
    cluster.helper("configure-ports", "--priority-networks", f"{args.host}/32",
                   "--no-regression-conf")
    cluster.configure_paths()
    if args.source_release == "4.1":
        set_config(cluster.fe_conf, {"enable_variant_v2": "false"})
    expected = {"source_release": args.source_release, "layout": args.layout}
    try:
        cluster.start()
        print(cluster.sql("SHOW BACKENDS", headers=True), flush=True)
        cluster.sql(f"CREATE DATABASE {DB}")
        create_table(cluster, args.layout)
        cluster.sql(f"SET group_commit=off_mode; INSERT INTO {DB}.{TABLE} VALUES {OLD_ROWS}")
        expected["committed"] = cluster.rows()
        assert [row[0] for row in expected["committed"]] == [1, 2, 3], expected
        for record, key, original in zip(expected["committed"][:2], (1, 2), ("c1", "c2")):
            assert record[:2] == [key, 0] and record[3:] == [str(key), original, "NULL", 1000 + key], record
            value = json.loads(record[2])
            assert value["hot"] == key and value["deep"] == {"old": original}, record
        assert expected["committed"][2] == [3, 1, "NULL", "NULL", "NULL", "NULL", 1003]
        expected["tablet"] = cluster.tablet()
        assert cluster.running_be_digest() == digest(old_output / "be/lib/doris_be")
        cluster.debug(LOAD_ERROR)
        cluster.debug(REPLAY_STOP)
        pending_rows = PENDING_ROWS
        if args.empty_string_root:
            pending_rows += ", " + EMPTY_STRING_ROW
            expected["empty_string_root"] = True
        print(cluster.sql(f"""SET group_commit=async_mode;
                            INSERT INTO {DB}.{TABLE} VALUES {pending_rows}"""), flush=True)
        wait_for(f"{args.source_release} WAL file", cluster.pending_wals)
        wait_for(f"{args.source_release} replay parked by the debug point",
                 lambda: cluster.matching_log_lines(REPLAY_STOP))
        assert cluster.rows() == expected["committed"], "Pending WAL became visible on the source cluster"
    finally:
        cluster.stop()
    expected["wals"] = snapshot_files(root, cluster.pending_wals())
    segments = (root / "be/storage/data").glob(f"*/{expected['tablet']}/*/*.dat")
    expected["segments"] = snapshot_files(root, sorted(segments))
    assert expected["wals"] and expected["segments"], expected
    expected["old_be_sha256"] = digest(root / "be/lib/doris_be")
    (args.state / "seed.json").write_text(json.dumps(expected, indent=2) + "\n")
    print(f"SEED_OK writer=V1 release={args.source_release} layout={args.layout} "
          f"WAL={len(expected['wals'])} committed_segments={len(expected['segments'])} "
          f"tablet={expected['tablet']} old_be_sha256={expected['old_be_sha256']}", flush=True)


def prepare_upgrade(args, expected):
    source = args.state / "seed"
    root = args.state / args.case
    root.mkdir()
    copy_package(args.fe_package or source / "fe", root / "fe", "fe")
    copy_package(args.be_package, root / "be", "be")
    for kind in ("fe", "be"):
        config = Path(kind) / "conf" / f"{kind}.conf"
        run("cp", source / config, root / config)
    run("cp", "-a", "--reflink=auto", source / "fe/doris-meta", root / "fe")
    for name in BE_STATE:
        run("cp", "-a", "--reflink=auto", source / "be" / name, root / "be")
    for key in ("wals", "segments"):
        assert snapshot_files(root, (root / path for path in expected[key])) == expected[key], key
    cluster = Cluster(args, root)
    cluster.configure_paths()
    if args.enable_variant_v2:
        set_config(cluster.fe_conf, {"enable_variant_v2": "true"})
    return cluster


def expect_rows(cluster, expected):
    actual = cluster.rows()
    assert actual == expected, f"Expected {expected}; got {actual}"
    return actual


def compact(cluster, tablet):
    def versions():
        status = json.loads(cluster.be_http(f"/api/compaction/show?tablet_id={tablet}"))
        assert not status["missing_rowsets"], status
        return [tuple(map(int, re.match(r"\[(\d+)-(\d+)\]", rowset).groups()))
                for rowset in status["rowsets"]]

    before = versions()
    assert len(before) >= 3, f"No independent old, replayed and new rowsets: {before}"
    status = json.loads(cluster.be_http(
        f"/api/compaction/run?tablet_id={tablet}&compact_type=full", "POST"))
    assert status["status"].lower() == "success", status
    expected = [(min(start for start, _ in before), max(end for _, end in before))]

    def merged():
        return versions() == expected

    wait_for(f"full compaction to replace {before} with {expected}", merged)
    print(f"COMPACTION_OK tablet={tablet} before={before} after={versions()}", flush=True)


def check(args):
    expected = json.loads((args.state / "seed.json").read_text())
    cluster = prepare_upgrade(args, expected)
    retained_wals = expected["wals"]
    if args.action in ("bad-checksum", "short-checksum", "short-payload"):
        # Only change the private copy of the verified seed.
        pending = cluster.pending_wals()
        assert len(pending) == 1 and pending[0].resolve().is_relative_to(cluster.root.resolve()), pending
        with pending[0].open("r+b") as wal:
            if args.action == "bad-checksum":
                wal.seek(-1, 2)
                checksum_byte = wal.read(1)[0]
                wal.seek(-1, 2)
                wal.write(bytes([checksum_byte ^ 1]))
            else:
                # With one record we know exactly which rows can become visible at either boundary.
                assert wal.read(4) == b"WAL1"
                wal.seek(4, 1)  # version
                column_ids_length = int.from_bytes(wal.read(8), "little")
                wal.seek(column_ids_length, 1)
                payload_length = int.from_bytes(wal.read(8), "little")
                end = wal.tell() + payload_length + 4
                assert end == pending[0].stat().st_size and payload_length > 0
                wal.truncate(end - (1 if args.action == "short-checksum" else 5))
        retained_wals = snapshot_files(cluster.root, pending)
        assert retained_wals != expected["wals"]
    try:
        cluster.start()
        print(cluster.sql("SHOW BACKENDS", headers=True), flush=True)
        upgraded_digest = cluster.running_be_digest()
        assert upgraded_digest == digest(args.be_package / "lib/doris_be")
        assert upgraded_digest != expected["old_be_sha256"]
        assert cluster.tablet() == expected["tablet"]
        print(f"UPGRADED_BE case={args.case} sha256={upgraded_digest}", flush=True)
        if args.action in ("red", "bad-checksum"):
            error = "checksum failed for wal=" if args.action == "bad-checksum" else args.red_error
            failures = wait_for("pending WAL rejected during replay",
                                lambda: cluster.matching_log_lines(error))
            assert snapshot_files(cluster.root, cluster.pending_wals()) == retained_wals
            committed = expect_rows(cluster, expected["committed"])
            print(f"RED_REPLAY_REJECTED case={args.case} committed_rows={len(committed)} "
                  f"pending_wal_retained=true: {failures[0]}", flush=True)
            return

        expected_replayed = expected["committed"] + PENDING_V2_ROWS
        if expected.get("empty_string_root"):
            expected_replayed.append(EMPTY_STRING_V2_ROW)
        if args.action == "short-payload":
            expected_replayed = expected["committed"]
        wait_for("pending WAL rows to become visible",
                 lambda: len(cluster.rows()) >= len(expected_replayed))
        wal_names = {Path(path).name for path in expected["wals"]}
        wait_for("successfully replayed WAL to be removed",
                 lambda: not any(path.name in wal_names
                                 for path in (cluster.root / "be/wal").rglob("*")))
        replayed = expect_rows(cluster, expected_replayed)
        old_segments = (cluster.root / path for path in expected["segments"])
        assert snapshot_files(cluster.root, old_segments) == expected["segments"]
        replayed_keys = [row[0] for row in replayed[len(expected["committed"]):]]
        print(f"REPLAY_OK case={args.case} rows={len(replayed)} "
              f"replayed_keys={replayed_keys} pending_wal_removed=true", flush=True)
        if args.action in ("short-checksum", "short-payload"):
            prefix = ("replay wal block without complete checksum" if args.action == "short-checksum"
                      else "ignore incomplete wal tail")
            wait_for("tail handling for the seeded WAL",
                     lambda: cluster.matching_log_lines(f"{prefix}, path={pending[0]}"))
            print(f"TAIL_OK boundary={args.action} visible_rows={len(replayed)}", flush=True)
            return
        cluster.sql(f"SET group_commit=off_mode; INSERT INTO {DB}.{TABLE} VALUES {NEW_ROWS}")
        before = expect_rows(cluster, expected_replayed + NEW_V2_ROWS)
        compact(cluster, expected["tablet"])
        after = expect_rows(cluster, before)
        if expected.get("source_release") == "4.1":
            cluster.sql(f"ALTER TABLE {DB}.{TABLE} RENAME COLUMN v payload")
            assert cluster.rows("payload") == after
            cluster.stop()
            cluster.start()
            assert cluster.tablet() == expected["tablet"]
            assert cluster.rows("payload") == after
            print(f"RENAMED_RESTART_OK case={args.case} rows={len(after)}", flush=True)
        rows_digest = hashlib.sha256(json.dumps(after, separators=(",", ":")).encode()).hexdigest()
        print(f"GREEN_OK case={args.case} rows_before={len(before)} rows_after={len(after)} "
              f"rows_sha256={rows_digest}", flush=True)
    finally:
        cluster.stop()


def main():
    if not __debug__:
        raise SystemExit("Run without Python optimization to enable the acceptance checks")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--old-repo", type=Path, required=True, help="Checkout with source FE/BE output")
    parser.add_argument("--source-release", choices=("4.0", "4.1"), default="4.0",
                        help="Source FE/BE release used for seed")
    parser.add_argument("--layout", choices=("sparse", "bucket-sparse", "doc"), default="sparse",
                        help="Source Variant layout used for seed")
    parser.add_argument("--state", type=Path, required=True, help="Private directory for snapshots")
    parser.add_argument("--helper", type=Path, required=True)
    parser.add_argument("--start-timeout", type=int, default=100, help="Seconds per cluster readiness check")
    parser.add_argument("--host", required=True, help="Local address used for BE registration")
    parser.add_argument("action", choices=("seed", "red", "bad-checksum", "short-checksum", "short-payload", "green"))
    parser.add_argument("--case", help="Unique name for the isolated upgrade run")
    parser.add_argument("--be-package", type=Path, help="BE package replacing the source BE")
    parser.add_argument("--fe-package", type=Path, help="FE package for a full upgrade")
    parser.add_argument("--enable-variant-v2", action="store_true",
                        help="Enable V2 execution when upgrading to a release branch")
    parser.add_argument("--empty-string-root", action="store_true",
                        help="Seed a pending empty SQL string and verify it replays as an object")
    parser.add_argument("--red-error", default="Unsupported VARIANT block format",
                        help="Expected replay error from the unmodified BE")
    args = parser.parse_args()
    if args.start_timeout <= 0:
        parser.error("--start-timeout must be positive")
    args.state = args.state.resolve()
    args.old_repo = args.old_repo.resolve()
    if args.action == "seed":
        if args.source_release == "4.0" and args.layout != "sparse":
            parser.error("bucket-sparse and doc seed layouts require --source-release 4.1")
        seed(args)
    else:
        if args.empty_string_root:
            parser.error("--empty-string-root applies to seed")
        if not args.case or not re.fullmatch(r"[a-z0-9][a-z0-9-]*", args.case) or not args.be_package:
            parser.error("replay cases require a simple --case name and --be-package")
        args.be_package = args.be_package.resolve()
        if args.fe_package:
            args.fe_package = args.fe_package.resolve()
        check(args)


if __name__ == "__main__":
    main()
