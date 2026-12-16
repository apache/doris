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
unset HIVE_BOOTSTRAP_GROUPS FS_PORT enablePaimonHms ICEBERG_POSTGRES_IMAGE
export HIVE_HOST_ALIAS=localhost
. "$root/prebake-common.sh"
unset THIRD_PARTY_PREBAKE_NAMESPACE
export THIRD_PARTY_PREBAKE_IMAGE_REPO=legacy/ice
if prebake_repository fluss; then exit 1; fi
export THIRD_PARTY_PREBAKE_NAMESPACE=doris-prebake
[[ $(prebake_repository fluss) == doris-prebake/fluss ]]
[[ $(FLUSS_PREBAKE_IMAGE_REPO=team/snapshot prebake_repository fluss) == team/snapshot ]]
[[ $(python3 "$root/docker-compose/iceberg/prebake.py" fingerprint) == dfd9f977dc6972bac890edf0a6a74e5ef9a193ea760343ba8b94390b2ec3ba33 ]]
[[ $(python3 "$root/docker-compose/hive/prebake.py" fingerprint hive2) == 56252d8b4dfe2bd5f5ec58e2744ade1bbb18e608fd2310d2e17f73056ad8ff0a ]]
[[ $(python3 "$root/docker-compose/hive/prebake.py" fingerprint hive3) == cb4745263174efbb0b41116a64cdd9eab20b25079fcc2b367b648960718e6ce0 ]]
[[ $(python3 "$root/docker-compose/fluss/prebake.py" fingerprint) == 079de2e3c9afcab1575426bd205f188dbd5d0e24ecbf0df55b46fba3d6ad8f62 ]]
echo 'PASS: namespace precedence and published fingerprints'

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
assert sql.count("ROWS:") == 30 and sql.count("OPTIONS('scan.snapshot-id'=") == 2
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
