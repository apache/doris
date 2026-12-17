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

"""Check legacy reads and escaped-path activation during a 4.1.5-to-4.2 rolling upgrade.

Supply unpacked packages and a reachable IPv4 address on this host. The test creates
a private cluster under a new --state directory and retains that directory for inspection.
"""

import argparse
import fcntl
import os
from contextlib import ExitStack
from pathlib import Path
import shutil
import subprocess
from types import SimpleNamespace

from variant_wal_upgrade import Cluster, copy_package, digest, get_config, set_config, set_process_paths, wait_for


def start_backend(root):
    env = {k: v for k, v in os.environ.items()
           if k.lower() not in ("http_proxy", "https_proxy", "all_proxy")}
    env["SKIP_CHECK_ULIMIT"] = "true"
    subprocess.run([str(root / "be/bin/start_be.sh"), "--daemon"], env=env, check=True, timeout=180)


def node(args, name, be, with_fe):
    root = args.state / name
    root.mkdir()
    if with_fe:
        copy_package(args.fe_package, root / "fe", "fe")
    else:
        shutil.copytree(args.fe_package / "conf", root / "fe/conf")
    copy_package(be, root / "be", "be")
    # The port allocator keys its lease by repository path. Give each node a distinct lease.
    lease = args.port_leases / name
    lease.mkdir(exist_ok=True)
    cluster = Cluster(SimpleNamespace(helper=args.helper, host=args.host, old_repo=lease,
                                      start_timeout=100), root)
    cluster.helper("configure-ports", "--priority-networks", f"{args.host}/32", "--no-regression-conf")
    cluster.configure_paths()
    return cluster


def ready_backends(fe, count):
    lines = fe.sql("SHOW BACKENDS", headers=True).splitlines()
    rows = [dict(zip(lines[0].split("\t"), line.split("\t"))) for line in lines[1:]]
    live = [r for r in rows if r["Alive"] == "true" and float(r["TotalCapacity"].split()[0]) > 0]
    return live if len(live) == count else []


def create_table(fe, name, escaped):
    fe.sql(f"""SET debug_variant_enable_doc_mode=false;
            CREATE TABLE rolling_variant.{name}(k INT, v VARIANT<PROPERTIES(
            "variant_max_subcolumns_count"="0","variant_enable_nested_group"="false")>)
            DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1
            PROPERTIES("replication_num"="2","variant_escape_dots_in_keys"="{escaped}")""")


def assert_replicas(fe, table, query, expected):
    backends = ready_backends(fe, 2)
    assert len(backends) == 2, backends
    ids = {be["BackendId"] for be in backends}
    def replicas_ready():
        lines = fe.sql(f"SHOW TABLETS FROM rolling_variant.{table}", headers=True).splitlines()
        replicas = [dict(zip(lines[0].split("\t"), row.split("\t"))) for row in lines[1:]]
        if (len(replicas) == 2 and {row["BackendId"] for row in replicas} == ids
                and len({row["Version"] for row in replicas}) == 1
                and all(row["State"] == "NORMAL" for row in replicas)):
            return {(row["TabletId"], row["ReplicaId"], row["BackendId"]) for row in replicas}
    replicas = wait_for("two current replicas", replicas_ready)
    for backend in backends:
        # The other replica must serve this scan. Both nodes belong exclusively to this run.
        addr = f'{backend["Host"]}:{backend["HeartbeatPort"]}'
        fe.sql(f'ALTER SYSTEM MODIFY BACKEND "{addr}" SET ("disable_query"="true")')
        try:
            result = fe.sql("SET enable_sql_cache=false; SET enable_query_cache=false; " + query)
            assert result == expected, (addr, result, expected)
        finally:
            fe.sql(f'ALTER SYSTEM MODIFY BACKEND "{addr}" SET ("disable_query"="false")')
    return replicas


def rolling(args):
    args.state = args.state.resolve()
    args.state.mkdir(parents=True)  # A fresh test state, with no existing database to modify.
    fe = node(args, "primary", args.be_package, True)
    old = node(args, "old", args.old_be_package, False)
    set_config(fe.fe_conf, {"allow_replica_on_same_host": "true", "be_exec_version": 13, "enable_variant_v2": "false",
                            "enable_variant_escape_dots_in_keys": "false",
                            "force_olap_table_replication_allocation": ""})
    with ExitStack() as cleanup:
        cleanup.callback(fe.stop)
        fe.start()
        wait_for("primary BE disk report", lambda: ready_backends(fe, 1))
        cleanup.callback(old.stop)
        start_backend(old.root)
        endpoint = f"{args.host}:{get_config(old.be_conf, 'heartbeat_service_port')}"
        fe.sql(f'ALTER SYSTEM ADD BACKEND "{endpoint}"')
        mixed = wait_for("mixed BE disk reports", lambda: ready_backends(fe, 2))
        assert len({row["Version"] for row in mixed}) == 2, mixed
        assert old.running_be_digest() == digest(args.old_be_package / "lib/doris_be")
        assert fe.running_be_digest() == digest(args.be_package / "lib/doris_be")
        fe.sql("CREATE DATABASE rolling_variant")
        create_table(fe, "legacy", "false")
        fe.sql("""SET group_commit='off_mode'; INSERT INTO rolling_variant.legacy
                  VALUES (1,parse_to_variant('{"a":{"b":7}}'))""")
        legacy = "SELECT k,cast(v['a']['b'] as bigint) FROM rolling_variant.legacy ORDER BY k"
        legacy_replicas = assert_replicas(fe, "legacy", legacy, "1\t7")
        fe.sql("ADMIN SET ALL FRONTENDS CONFIG ('enable_variant_v2'='true')")
        try:
            create_table(fe, "escaped", "true")
        except subprocess.CalledProcessError as error:
            assert "disabled during rolling upgrades" in error.stderr, error.stderr
        else:
            raise AssertionError("escaped CREATE must fail until the format is enabled")
        assert_replicas(fe, "legacy", legacy, "1\t7")
        print("MIXED_OK legacy=7 escaped_ddl_rejected=true", flush=True)

        old.stop()
        # Keep the old storage directory, WAL and endpoint. Switch only the executable package.
        upgraded = args.state / "upgraded"
        copy_package(args.be_package, upgraded / "be", "be")
        shutil.copytree(old.root / "fe/conf", upgraded / "fe/conf")
        shutil.copyfile(old.be_conf, upgraded / "be/conf/be.conf")
        set_process_paths(upgraded, "be")
        set_process_paths(upgraded, "fe")
        new = Cluster(old.args, upgraded)
        cleanup.callback(new.stop)
        start_backend(upgraded)
        def both_current():
            rows = ready_backends(fe, 2)
            return rows and len({r["Version"] for r in rows}) == 1
        wait_for("upgraded heartbeat", both_current)
        assert new.running_be_digest() == digest(args.be_package / "lib/doris_be")
        fe.sql("ADMIN SET ALL FRONTENDS CONFIG ('be_exec_version'='14')")
        fe.sql("ADMIN SET ALL FRONTENDS CONFIG ('enable_variant_escape_dots_in_keys'='true')")
        create_table(fe, "escaped", "true")
        fe.sql("""SET group_commit='off_mode'; INSERT INTO rolling_variant.escaped
                  VALUES (1,parse_to_variant('{"a.b":10,"a":{"b":20}}'))""")
        assert_replicas(fe, "escaped", "SELECT k, cast(v['a.b'] as bigint), cast(v['a']['b'] as bigint) "
                            "FROM rolling_variant.escaped ORDER BY k", "1\t10\t20")
        after = assert_replicas(fe, "legacy", legacy, "1\t7")
        assert after == legacy_replicas, (after, legacy_replicas)
        print("UPGRADED_OK both_replicas=true legacy=7 escaped=10/20", flush=True)


if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("Run without Python optimization to enable the acceptance checks")
    parser = argparse.ArgumentParser(description=__doc__)
    for option in ("state", "helper", "old-be-package", "fe-package", "be-package"):
        parser.add_argument("--" + option, required=True, type=Path)
    parser.add_argument("--host", required=True)
    parser.add_argument("--port-leases", type=Path,
                        default=Path(__file__).resolve().parents[2] / "tmp/variant-rolling-leases",
                        help="Stable directory for this worker's two port leases")
    args = parser.parse_args()
    args.port_leases.mkdir(parents=True, exist_ok=True)
    with (args.port_leases / "run.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        rolling(args)
