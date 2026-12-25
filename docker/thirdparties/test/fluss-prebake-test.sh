#!/usr/bin/env bash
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

# Use the real launcher and snapshot metadata checks with a recording Docker CLI.
set -euo pipefail
root=$(cd "$(dirname "$0")/.." && pwd)
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
export PYTHONDONTWRITEBYTECODE=1 IP_HOST=192.0.2.10 CONTAINER_UID=fixture-
export THIRD_PARTY_PREBAKE_ENABLED=1 THIRD_PARTY_PREBAKE_REGISTRY=registry.invalid
unset THIRD_PARTY_PREBAKE_USER THIRD_PARTY_PREBAKE_PASSWORD DOCKER_CONTEXT DOCKER_DEFAULT_PLATFORM
unset FLUSS_PREBAKE_CANDIDATE FLUSS_PREBAKE_IMAGE_REPO FLUSS_HOST_IP FLUSS_REMOTE_DATA_DIR
unset HIVE_BOOTSTRAP_GROUPS FS_PORT ICEBERG_POSTGRES_IMAGE
export HIVE_HOST_ALIAS=localhost
. "$root/prebake-common.sh"
unset THIRD_PARTY_PREBAKE_NAMESPACE
export THIRD_PARTY_PREBAKE_IMAGE_REPO=legacy/ice
if prebake_repository fluss; then exit 1; fi
export THIRD_PARTY_PREBAKE_NAMESPACE=doris-prebake
[[ $(prebake_repository fluss) == doris-prebake/fluss ]]
[[ $(FLUSS_PREBAKE_IMAGE_REPO=team/snapshot prebake_repository fluss) == team/snapshot ]]
iceberg_fp=$(python3 "$root/docker-compose/iceberg/prebake.py" fingerprint)
hive2_fp=$(python3 "$root/docker-compose/hive/prebake.py" fingerprint hive2)
hive3_fp=$(python3 "$root/docker-compose/hive/prebake.py" fingerprint hive3)
fluss_fp=$(python3 "$root/docker-compose/fluss/prebake.py" fingerprint)
for component_fp in "$iceberg_fp" "$hive2_fp" "$hive3_fp" "$fluss_fp"; do
    [[ $component_fp =~ ^[0-9a-f]{64}$ ]]
done
[[ $(python3 "$root/docker-compose/fluss/prebake.py" fingerprint) == "$fluss_fp" ]]
[[ $hive2_fp != "$hive3_fp" ]]
echo 'PASS: namespace precedence and deterministic fingerprints'

cd "$tmp"
mkdir -p bin docker-compose/hive/scripts/bootstrap image
cp "$root"/{run-thirdparties-docker.sh,docker-command.sh,docker-health.sh,custom_settings.env,juicefs-helpers.sh,prebake-common.*} .
cp "$root/docker-compose/hive/scripts/bootstrap/bootstrap-groups.sh" docker-compose/hive/scripts/bootstrap/
(cd "$root" && git ls-files -z docker-compose/fluss | tar --null -T - -cf -) | tar -xf -
dir="$tmp/docker-compose/fluss"
export DOCKER_HOST="unix://$tmp/docker.sock" EVENTS="$tmp/events" IMAGE="$tmp/image"
export PATH="$tmp/bin:$PATH"
echo 'echo jar >>"$EVENTS"' >"$dir/fetch-paimon-s3.sh"
(
    cd "$dir"
    python3 - <<'PY'
import io
import json
import os
from pathlib import Path
import tarfile
import prebake as p
from scripts import verify_fixture as v

def reject(fn, *args):
    try:
        fn(*args)
    except ValueError:
        return
    raise AssertionError("invalid input accepted")

fp = p.identity()["fingerprint"]
os.environ.update(CONTAINER_UID="different-", FLUSS_HOST_IP="192.0.2.99")
assert len(fp) == 64 and fp == p.identity()["fingerprint"]
for name in ("sql/init.sql", "sql/init-lake-tail.sql", "fixture-jars.manifest", "scripts/run-init-sql.sh"):
    path = Path(name)
    saved = path.read_bytes()
    path.write_bytes(saved + b"\n")
    assert p.identity()["fingerprint"] != fp
    path.write_bytes(saved)

def archive(stream, extra=None):
    with tarfile.open(fileobj=stream, mode="w:gz") as tf:
        for name in v.DIRECTORIES:
            member = tarfile.TarInfo(name)
            member.type = tarfile.DIRTYPE
            tf.addfile(member)
        for name in ("receipt.json", "state/tablet/.fluss_cleanshutdown",
                     "state/tablet/high-watermark-checkpoint", "state/tablet/recovery-point-offset-checkpoint"):
            tf.addfile(tarfile.TarInfo(name))
        if extra:
            tf.addfile(extra)

for bad in ("../escape", "/absolute", "state/minio/../../escape", "remote", "unrelated", "remote/link"):
    member = tarfile.TarInfo(bad)
    if bad.endswith("link"):
        member.type = tarfile.SYMTYPE
        member.linkname = "/etc"
    stream = io.BytesIO()
    archive(stream, member)
    stream.seek(0)
    reject(p.check_archive, stream)

image = Path(os.environ["IMAGE"])
with (image / "snapshot.tar.gz").open("wb") as stream:
    archive(stream)
p.clean_commit = lambda: "1" * 40
p.manifest(image, True)
manifest = image / "manifest.json"
good = manifest.read_bytes()
for field in ("component", "platform", "remote_root", "fingerprint", "schema_version", "snapshot_sha256"):
    data = json.loads(good)
    data[field] = "bad"
    manifest.write_text(json.dumps(data))
    reject(p.manifest, image, False)
manifest.write_bytes(good)
p.manifest(image, False)
bad = json.loads(good)
bad["fingerprint"] = "0" * 64
(image / "bad.json").write_text(json.dumps(bad))
for d in v.DIRECTORIES:
    (image / d).mkdir(parents=True)
tablet = image / "state/tablet"
reject(v.physical, image)
(tablet / ".fluss_cleanshutdown").touch()
(tablet / "high-watermark-checkpoint").write_text("0\n63\n" + "".join(f"1 {i} 7\n" for i in range(63)))
(tablet / "recovery-point-offset-checkpoint").write_text("different")
reject(v.physical, image)
reject(v.remote_file, image, "/another/checkout/kv/file")
# A same-key update preserves counts and ID sums. Only a read of the
# coordinator's exact Paimon snapshot can prove the lake saw the new value.
lake = {name: n for n, name in enumerate(v.LAKE, 41)}
queries = []
def fake_docker(*args, stdin=None, **kwargs):
    if stdin is None:
        assert args[1].endswith("fluss-jobmanager")
        return b'{"jobs": []}'
    queries.append(stdin.decode())
    markers = [f"| ROWS:{name}={count}" + (f"/{v.SUMS[name]}" if name in v.SUMS else "") + " |"
               for name, count in v.ROWS.items()]
    return "\n".join(markers + updates).encode()

v.docker = fake_docker
updates = ["| LAKE:lake_pk=lp2-lake |", "| LAKE:lake_pk_multi=m5-lake |"]
v.verify_sql(lake)
sql, = queries
assert sql.count("ROWS:") == len(v.ROWS) and sql.count("OPTIONS('scan.snapshot-id'=") == 2
assert "CREATE CATALOG paimon_catalog" in sql
for table, key in [("lake_pk", 2), ("lake_pk_multi", 5)]:
    assert (f"FROM paimon_catalog.fluss_test.{table} /*+ OPTIONS('scan.snapshot-id'='{lake[table]}') */ "
            f"WHERE id = {key}") in sql
updates[0] = "| LAKE:lake_pk=lp2 |"
reject(v.verify_sql, lake)
updates = ["| LAKE:lake_pk=lp2-lake |"]
reject(v.verify_sql, lake)
reject(v.verify_sql, dict(lake, lake_pk="invalid"))
assert len(queries) == 3

# Export verification accepts newly added tables/watermarks/objects while still
# enforcing per-table core buckets, checkpoint consistency, KV boundaries and Parquet data.
meta = image.parent / "meta"
(meta / "state/tablet").mkdir(parents=True)
(meta / "remote/lake").mkdir(parents=True)
(meta / "remote/lake/offsets").write_bytes(b"offsets")
hwm = meta / "state/tablet/high-watermark-checkpoint"
hwm.write_text("0\n65\n" + "".join(f"1 {i} 7\n" for i in range(65)))
assert len(v.watermarks(meta)) == 65
for bad_hwm in ("0\n65\n1 0 7\n", "0\n62\n" + "".join(f"1 {i} 7\n" for i in range(62)),
                "1\n63\n" + "".join(f"1 {i} 7\n" for i in range(63)), "0\nabc\n"):
    hwm.write_text(bad_hwm)
    reject(v.watermarks, meta)

os.environ.update(
    FLUSS_HOST_IP="192.0.2.99",
    DOCKER_FLUSS_COORDINATOR_EXTERNAL_PORT="19123",
    DOCKER_FLUSS_TABLET_EXTERNAL_PORT="19124",
)
core_ids = {name: idx for idx, name in enumerate(v.ROWS, 1)}
extra_id = len(v.ROWS) + 1
pk_ids = {core_ids[name] for name in v.PK} | {extra_id}
for name in sorted(v.PK):
    tid = core_ids[name]
    parts, _ = v.CORE_BUCKETS[name]
    pid = tid * 100
    snap_dir = meta / (f"remote/kv/fluss_test/t{tid}/p{pid}/b0/snap-1" if parts is not None
                       else f"remote/kv/fluss_test/t{tid}/b0/snap-1")
    snap_dir.mkdir(parents=True)
    snap_loc = f"{v.REMOTE}/{snap_dir.relative_to(meta / 'remote').as_posix()}"
    payload = {
        "table_id": tid,
        "bucket_id": 0,
        "snapshot_id": 1,
        "log_offset": 7,
        "snapshot_location": snap_loc,
        "kv_snapshot_handle": {"shared_file_handles": [], "private_file_handles": []},
    }
    if parts is not None:
        payload["partition_id"] = pid
    (snap_dir / "_METADATA").write_text(json.dumps(payload))
extra_snap = meta / f"remote/kv/fluss_test/t{extra_id}/b0/snap-1"
extra_snap.mkdir(parents=True)
(extra_snap / "_METADATA").write_text(json.dumps({
    "table_id": extra_id,
    "bucket_id": 0,
    "snapshot_id": 1,
    "log_offset": 7,
    "snapshot_location": f"{v.REMOTE}/kv/fluss_test/t{extra_id}/b0/snap-1",
    "kv_snapshot_handle": {"shared_file_handles": [], "private_file_handles": []},
}))

def build_core_marks():
    entries = []
    for name, (parts, buckets) in v.CORE_BUCKETS.items():
        tid = core_ids[name]
        if parts is None:
            for b in range(buckets):
                entries.append((tid, b, 7))
        else:
            for p_idx in range(parts):
                pid = tid * 100 + p_idx
                for b in range(buckets):
                    entries.append((tid, pid, b, 7))
    return entries

def write_marks(entries):
    hwm.write_text(f"0\n{len(entries)}\n" + "".join(" ".join(map(str, e)) + "\n" for e in entries))

core_entries = build_core_marks()
assert len(core_entries) == v.MIN_WATERMARKS == 63
all_entries = core_entries + [(extra_id, 0, 7), (extra_id, 1, 7)]
write_marks(all_entries)
table_names = list(v.ROWS) + ["extra_pk"]
def fake_zk(commands):
    out = []
    for cmd in commands:
        if cmd == "get /fluss/coordinators/active":
            out.append({"listeners": "FLUSS://192.0.2.99:19123"})
        elif cmd == "get /fluss/tabletservers/ids/0":
            out.append({"listeners": "FLUSS://192.0.2.99:19124"})
        elif cmd == "ls /fluss/metadata/databases/fluss_test/tables":
            out.append(list(table_names))
        elif cmd.startswith("get /fluss/metadata/databases/fluss_test/tables/"):
            name = cmd.rsplit("/", 1)[1]
            out.append({"table_id": core_ids[name], "properties": {"table.log.ttl": "0ms"}, "remote_data_dir": v.REMOTE})
        elif cmd.endswith("/laketable"):
            out.append({"lake_snapshots": [{"snapshot_id": 1, "tiered_offsets": f"{v.REMOTE}/lake/offsets",
                                            "readable_offsets": f"{v.REMOTE}/lake/offsets"}]})
        elif cmd.endswith("/lake_part/partitions"):
            out.append(["20260101"])
        elif cmd.endswith("/lake_pk_part/partitions"):
            out.append(["20260101", "20260103"])
        elif cmd.endswith("/leader_isr"):
            out.append({"leader": 0, "isr": [0]})
        elif "/snapshots/" in cmd:
            if "/partitions/" in cmd:
                pid = int(cmd.split("/partitions/")[1].split("/")[0])
                match = next(meta.glob(f"remote/kv/fluss_test/t*/p{pid}/b0/snap-1/_METADATA"))
                # Find the exact partitioned PK table owning this snapshot in kv_snapshots order.
                tid = json.loads(match.read_bytes())["table_id"]
                rel = f"kv/fluss_test/t{tid}/p{pid}/b0/snap-1/_METADATA"
            else:
                tid = int(cmd.split("/tables/")[1].split("/")[0])
                rel = f"kv/fluss_test/t{tid}/b0/snap-1/_METADATA"
            out.append({"metadata_path": f"{v.REMOTE}/{rel}", "snapshot_id": 1, "log_offset": 7})
        else:
            raise AssertionError(f"unexpected zk command: {cmd}")
    return out

saved_zk = v.zk
v.zk = fake_zk
try:
    checked_lake, checked_marks, kv_count = v.check_metadata(meta)
    assert len(checked_marks) == len(all_entries) and kv_count == len(pk_ids)
    # Missing a core table must still fail.
    table_names.remove("log_basic")
    reject(v.check_metadata, meta)
    table_names.append("log_basic")
    # Losing one bucket of a 2-bucket core table must fail even when total >= MIN_WATERMARKS.
    write_marks([e for e in all_entries if e[:2] != (core_ids["log_empty"], 1)] + [(extra_id, 2, 7)])
    reject(v.check_metadata, meta)
    # Losing one bucket of a partitioned core table must also fail.
    write_marks([e for e in all_entries if e[:3] != (core_ids["lake_pk_part"], core_ids["lake_pk_part"] * 100 + 1, 1)]
                + [(extra_id, 2, 7)])
    reject(v.check_metadata, meta)
    write_marks(all_entries)
    # Missing a core PK KV snapshot must still fail.
    removed_meta = meta / f"remote/kv/fluss_test/t{core_ids['pk_basic']}/b0/snap-1/_METADATA"
    saved_meta = removed_meta.read_bytes()
    removed_meta.unlink()
    reject(v.check_metadata, meta)
    removed_meta.write_bytes(saved_meta)
finally:
    v.zk = saved_zk

# Ephemeral container helper in verify_fixture.py must remove any cidfile container on start failure.
ephemeral_calls = []
saved_run = v.subprocess.run
saved_docker = v.docker
def fake_fail_run(*args, **kwargs):
    cid_idx = args.index("--cidfile") + 1
    cid_path = Path(args[cid_idx])
    assert not cid_path.exists()
    cid_path.write_text("abcdef1234567890\n")
    raise ValueError("docker run failed (exit 125)")
def fake_cleanup_run(cmd, **kwargs):
    ephemeral_calls.append(cmd)
    class Res:
        returncode = 0
        stdout = "created|simulated start failure\n"
    return Res()
v.docker = fake_fail_run
v.subprocess.run = fake_cleanup_run
try:
    reject(v.docker_run_ephemeral, "--network", "none", "alpine:3.20", "true")
finally:
    v.docker = saved_docker
    v.subprocess.run = saved_run
assert any(cmd[:3] == ["docker", "inspect", "--format"] and cmd[-1] == "abcdef1234567890" for cmd in ephemeral_calls)
assert ["docker", "rm", "-fv", "abcdef1234567890"] in ephemeral_calls

# Sending SIGTERM directly to verify_fixture.py must also unwind and force-remove the container.
import signal as sig
import subprocess as sp
import sys as _sys
import time
sig_dir = image.parent / "py-sig"
sig_dir.mkdir()
sig_log = sig_dir / "docker.log"
sig_ready = sig_dir / "ready"
sig_docker = sig_dir / "docker"
sig_docker.write_text(f"""#!/usr/bin/env bash
set -eu
echo "$*" >>"{sig_log}"
if [[ $1 == run ]]; then
    cidfile="" prev=""
    for arg in "$@"; do
        if [[ $prev == --cidfile ]]; then cidfile=$arg; break; fi
        prev=$arg
    done
    printf '%s\\n' deadbeef99887766 >"$cidfile"
    : >"{sig_ready}"
    exec sleep 30
fi
if [[ $1 == inspect ]]; then
    echo 'running|'
fi
""")
sig_docker.chmod(0o755)
env_sig = dict(os.environ, PATH=f"{sig_dir}:{os.environ['PATH']}")
proc = sp.Popen([_sys.executable, "-c",
                 "from scripts import verify_fixture as v; v.docker_run_ephemeral('--network', 'none', 'alpine:3.20', 'true')"],
                env=env_sig, stdout=sp.PIPE, stderr=sp.PIPE, text=True)
for _ in range(100):
    if sig_ready.exists():
        break
    time.sleep(0.05)
assert sig_ready.exists()
proc.send_signal(sig.SIGTERM)
_, sig_err = proc.communicate(timeout=10)
assert proc.returncode == 143, proc.returncode
assert "rm -fv deadbeef99887766" in sig_log.read_text()
assert "Removing leftover ephemeral container deadbeef9988 (running|)" in sig_err

parquet_bytes = b"PAR1samplePAR1"
minio_entries = [
    {"type": "file", "key": f"fluss_test.db/{name}/snapshot/snapshot-{sid}", "size": 12, "etag": "e1"}
    for name, sid in checked_lake.items()
] + [
    {"type": "file", "key": f"fluss_test.db/{table}/bucket-0/data-0.parquet", "size": len(parquet_bytes), "etag": "e2"}
    for table in ("big_log", "big_pk", "lake_pk")
] + [
    {"type": "file", "key": "fluss_test.db/extra_lake/snapshot/snapshot-1", "size": 12, "etag": "e3"},
]
def fake_mc(*args, **kwargs):
    if args[3] == "ls":
        return "\n".join(json.dumps(e) for e in minio_entries).encode()
    if args[3] == "cat":
        return parquet_bytes
    raise AssertionError(f"unexpected mc args: {args}")

v.docker = fake_mc
assert len(v.check_objects(checked_lake)["objects"]) == len(minio_entries)
saved_entries = list(minio_entries)
minio_entries.clear()
reject(v.check_objects, checked_lake)
minio_entries.extend(saved_entries[1:])
reject(v.check_objects, checked_lake)
minio_entries[:] = saved_entries
parquet_bytes = b"PAR1brokenBAD!"
reject(v.check_objects, checked_lake)
print("PASS: dynamic Fluss watermarks, core subsets and MinIO checks")
print("PASS: pinned Paimon updates, stale and missing lake values")
print("PASS: producer inputs, manifests, unsafe members and checkpoint gates")
PY
)

cat >"$dir/scripts/verify-fixture.sh" <<'VERIFY'
if [[ ${3:-} == --offline ]]; then
    echo physical >>"$EVENTS"
    [[ $CASE != physical && $CASE != stage-failure ]]
else
    echo verify >>"$EVENTS"
    [[ $CASE != verify ]]
fi
VERIFY
cat >bin/docker <<'DOCKER'
#!/usr/bin/env bash
set -eu
case "$1" in
    info) echo '["name=rootless"]' ;;
    version) echo linux/amd64 ;;
    pull)
        echo "pull $2" >>"$EVENTS"
        case "$CASE" in
            missing|reset-failure) echo 'manifest unknown' >&2; exit 1 ;;
            signal) kill -TERM "$$" ;;
        esac
        echo "Digest: sha256:$(printf '%064d' 1)" ;;
    image) echo local-image ;;
    run)
        case "$*" in
            *'cat /snapshot/manifest.json')
                if [[ $CASE == manifest ]]; then cat "$IMAGE/bad.json"; else cat "$IMAGE/manifest.json"; fi ;;
            *'sha256sum -c -'*)
                # Run the real integrity check against a disposable mount.
                while [[ $1 != sh ]]; do shift; done
                script=${3//\/snapshot\//$IMAGE/}
                if [[ $CASE == archive ]]; then printf x >>"$IMAGE/snapshot.tar.gz"; fi
                sh -ec "$script" sh "$5" "$6" ;;
            *'tar --numeric-owner'*) echo extract >>"$EVENTS" ;;
            *' empty'|*' cold')
                echo "reset ${!#}" >>"$EVENTS"
                if [[ $CASE == reset-failure && ${!#} == cold ]]; then exit 9; fi ;;
            *'find /fixture'*) [[ $CASE != stage-failure ]] ;;
            *) exit 91 ;;
        esac ;;
    compose)
        case " $* " in
            *" down "*)
                if [[ $CASE == down-failure ]] && grep -qx core "$EVENTS"; then exit 7; fi
                echo down >>"$EVENTS" ;;
            *" up "*)
                if [[ "$*" == *"fixture-fluss-tablet-server"* ]]; then
                    [[ "$*" != *jobmanager* && "$*" != *sql-client* ]]
                    echo core >>"$EVENTS"
                    [[ $CASE != up && $CASE != down-failure ]] || exit 8
                else
                    echo cold >>"$EVENTS"
                fi ;;
            *" logs "*|*" ps "*) : ;;
            *) exit 92 ;;
        esac ;;
    ps) : ;;
    *) exit 93 ;;
esac
DOCKER
chmod +x bin/docker
log=logs/start_fluss.log
fp=$(bash "$dir/prebake.sh" fingerprint)
cp "$IMAGE/snapshot.tar.gz" good.tar.gz
launch() {
    export CASE=$1
    : >"$EVENTS"
    cp good.tar.gz "$IMAGE/snapshot.tar.gz"
    bash run-thirdparties-docker.sh -c fluss "${@:2}" >launcher.log 2>&1
}
summary() {
    [[ $(grep -c '^PREBAKE_SUMMARY ' "$log") == 1 ]]
    grep -Eq "^PREBAKE_SUMMARY component=fluss result=$1 fp=${fp:0:12} restore_s=[0-9]+ up_s=[0-9]+ verify_s=[0-9]+ total_s=[0-9]+ reason=$2$" "$log"
}

launch hit
summary hit ok
grep -Fxq "pull registry.invalid/doris-prebake/fluss:$fp" "$EVENTS"
grep -qx verify "$EVENTS"
if grep -qx cold "$EVENTS"; then exit 1; fi
for fault in missing manifest archive physical up verify; do
    launch "$fault"
    reason=restore
    if [[ $fault == up || $fault == verify ]]; then reason=$fault; fi
    summary fallback "${reason}_[0-9]+"
    [[ $(grep -c '^pull ' "$EVENTS") == 1 && $(grep -cx cold "$EVENTS") == 1 ]]
    [[ $(tail -2 "$EVENTS") == $'reset cold\ncold' ]]
    if [[ $fault == archive || $fault == manifest ]]; then
        if grep -qx extract "$EVENTS"; then exit 1; fi
    fi
done
for fault in reset-failure stage-failure down-failure signal; do
    if launch "$fault"; then echo "accepted $fault" >&2; exit 1; fi
    grep -q '^pull ' "$EVENTS"
    if grep -qx cold "$EVENTS" || grep -q '^PREBAKE_SUMMARY ' "$log"; then exit 1; fi
done
# A foreign candidate must be rejected before contacting either registry.
FLUSS_PREBAKE_CANDIDATE="registry.invalid/other/fluss@sha256:$(printf '%064d' 1)" launch hit
summary fallback restore_1
if grep -q '^pull ' "$EVENTS"; then exit 1; fi
[[ $(grep -cx cold "$EVENTS") == 1 ]]

# Stop must still work without the snapshot tooling or network helper.
rm "$dir"/{prebake.py,prebake.sh,fetch-paimon-s3.sh,fluss-network.sh}
FLUSS_HOST_IP=127.0.0.1 launch signal --stop
[[ $(cat "$EVENTS") == down ]]
echo 'PASS: hit, one fallback, cleanup failure, interruption, stop and summary'
