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

# Isolated launcher tree, filesystem image and registry. No daemon or network needed.
set -euo pipefail

root=$(cd "$(dirname "$0")/.." && pwd)
sandbox=$(mktemp -d)
trap 'rm -rf "$sandbox"' EXIT
export sandbox PYTHONDONTWRITEBYTECODE=1
fixture="$sandbox/thirdparties"
ice="$fixture/docker-compose/iceberg"
export ice
mkdir -p "$sandbox/bin" "$ice/scripts" "$fixture/docker-compose/hive/scripts/bootstrap"
cp "$root"/{run-thirdparties-docker.sh,prebake-common.sh,prebake-common.py,docker-command.sh,docker-health.sh,juicefs-helpers.sh,custom_settings.env} "$fixture"
cp "$root/docker-compose/hive/scripts/bootstrap/bootstrap-groups.sh" "$fixture/docker-compose/hive/scripts/bootstrap"
src="$root/docker-compose/iceberg"
iceberg_fp=$(python3 "$src/prebake.py" fingerprint)
[[ $iceberg_fp =~ ^[0-9a-f]{64}$ ]]
[[ $(python3 "$src/prebake.py" fingerprint) == "$iceberg_fp" ]]
awk '
    /^  [a-z-]+:/ {service=$1}
    /ICEBERG_PREBAKE_RESTORED=/ {count[service]++; total++}
    END {exit !(total == 2 && count["spark-iceberg:"] == 1 && count["mc:"] == 1)}
' "$src/iceberg.yaml.tpl"
cp "$src"/{prebake.sh,prebake.py,Dockerfile.snapshot,iceberg.env,iceberg.yaml.tpl,entrypoint.sh.tpl,spark-defaults.conf,prepare-data.sh,fixture-jars.manifest} "$ice"
cp "$src"/scripts/{init-warehouse.sh,verify-fixture.sh} "$ice/scripts"
cp -R "$src"/scripts/{create_preinstalled_scripts,preinstalled_data} "$ice/scripts"
echo 'echo prepare-jars >>"$sandbox/events"' >"$ice/prepare-jars.sh"
cd "$ice"
python3 - <<'PY'
import hashlib, os, pathlib, zipfile
p = pathlib.Path(os.environ["sandbox"]) / "seed.zip"
with zipfile.ZipFile(p, "w") as z:
    z.writestr("iceberg_data/input/pgdata/PG_VERSION", "14\n")
    z.writestr("iceberg_data/input/minio/warehouse/seed", "seed")
pathlib.Path("fixture-archives.manifest").write_text("iceberg_data seed.zip " + hashlib.sha256(p.read_bytes()).hexdigest() + "\n")
PY

# This is an independent test repository, including for untracked-input checks.
git init -q
git add -f .
git -c user.name=Fixture -c user.email=test@example.invalid -c commit.gpgsign=false commit -qm fixture
export PATH="$sandbox/bin:$PATH" CONTAINER_UID=test- ICEBERG_FIXTURE_URL_PREFIX="file://$sandbox"
export THIRD_PARTY_PREBAKE_REGISTRY=registry.invalid THIRD_PARTY_PREBAKE_IMAGE_REPO=tests/iceberg
export DOCKER_HOST="unix://$sandbox/daemon.sock" DOCKER_CONFIG="$sandbox/original"
export original="$DOCKER_CONFIG"
mkdir "$original"
printf '{"credsStore":"offline-test"}\n' >"$original/config.json"
unset THIRD_PARTY_PREBAKE_NAMESPACE ICEBERG_PREBAKE_IMAGE_REPO
unset THIRD_PARTY_PREBAKE_ENABLED ICEBERG_CLEAN_RESET ICEBERG_POSTGRES_IMAGE ICEBERG_PREBAKE_CANDIDATE
unset THIRD_PARTY_PREBAKE_USER THIRD_PARTY_PREBAKE_PASSWORD DOCKER_DEFAULT_PLATFORM DOCKER_CONTEXT
unset ICEBERG_FIXTURE_MANIFEST ICEBERG_ARCHIVE_CACHE_DIR ICEBERG_DATA_DIR
export digest="sha256:$(printf '%064d' 1)"
export ref="$THIRD_PARTY_PREBAKE_REGISTRY/$THIRD_PARTY_PREBAKE_IMAGE_REPO@$digest"
cat >"$sandbox/bin/mc" <<'STUB'
#!/usr/bin/env bash
echo "mc $*" >>"$sandbox/events"
case "$1" in
    alias|ls) exit 0 ;;
    stat) [[ "$2" != *lance/all_types.lance* || -z "${MISSING_OBJECT:-}" ]] ;;
    *) exit 92 ;;
esac
STUB
cat >"$sandbox/bin/docker" <<'STUB'
#!/usr/bin/env bash
set -eu
hit=${ICEBERG_PREBAKE_RESTORED:-0}
log="$sandbox/events"
echo "$1 $hit $*" >>"$log"
case $1 in
    info) echo '["name=rootless"]' ;;
    version) echo "${ENGINE_PLATFORM:-linux/amd64}" ;;
    context) echo "unix://$sandbox/daemon.sock" ;;
    login)
        [[ $DOCKER_CONFIG != "$original" && "$DOCKER_HOST" == "unix://$sandbox/daemon.sock" ]]
        [[ -z ${DOCKER_CONTEXT:-} ]]
        grep -Fq '"auths":{"registry.invalid":{}}' "$DOCKER_CONFIG/config.json"
        ! grep -q 'credsStore' "$DOCKER_CONFIG/config.json" || exit 90
        read -r supplied
        [[ -n "$supplied" ]]
        echo "$DOCKER_CONFIG" >"$sandbox/auth-path"
        ;;
    pull)
        if [[ -n ${THIRD_PARTY_PREBAKE_USER:-} ]]; then
            [[ $DOCKER_CONFIG == "$(cat "$sandbox/auth-path")" && -d "$DOCKER_CONFIG" ]]
        else
            [[ $DOCKER_CONFIG == "$original" ]]
        fi
        if [[ $2 != *@* && ! -f "$sandbox/published" ]]; then
            echo "manifest unknown" >&2
            exit 1
        fi
        echo "Digest: ${REMOTE_DIGEST:-$digest}"
        ;;
    tag) ;;
    push) touch "$sandbox/published" ;;
    image) echo locked-image-id ;;
    create) [[ "$*" == 'create --pull=never locked-image-id /noop' ]]; echo carrier ;;
    cp) cp "$sandbox/image/${2##*/}" "$3" ;;
    rm) ;;
    inspect) echo "exited 0" ;;
    build)
        context=${!#}
        [[ $(ls -A "$context" | wc -l) -eq 3 ]]
        mkdir -p "$sandbox/image"
        cp "$context"/* "$sandbox/image/"
        ;;
    run)
        [[ "$DOCKER_CONFIG" == "$original" ]]
        case "$*" in
            *pg_controldata*) echo "Database cluster state: shut down" ;;
            *"id -u postgres"*) echo "501:502 14" ;;
            *)
                args="$*"
                mount=${args#*source=}
                dest=${mount%%,target=*}
                case "$*" in
                    *"-czf -"*) tar -czf - -C "$dest" input/pgdata input/minio_data output/spark-warehouse ;;
                    *'chown "$1" /fixture/input/pgdata'*) [[ "$*" == *"501:502" ]] ;;
                    *target=/snapshot.tar.gz*)
                        [[ "$*" == *"501:502 14" ]]
                        tar -xzf "$sandbox/image/snapshot.tar.gz" -C "$dest"
                        if [[ -n ${BREAK_EXTRACT:-} ]]; then touch "$dest/partial"; exit 44; fi
                        ;;
                    *)
                        if [[ -n ${FAIL_CLEANUP:-} && "$dest" == */.restore.* ]]; then exit 45; fi
                        find "$dest" -mindepth 1 -maxdepth 1 -exec rm -rf -- {} +
                        ;;
                esac ;;
        esac ;;
    compose)
        [[ "$DOCKER_CONFIG" == "$original" ]]
        shift 5
        echo "compose:$hit:$*" >>"$log"
        case "$1" in
            down|stop) ;;
            ps) echo test-id ;;
            up)
                if [[ "$hit" == 1 ]]; then
                    [[ ! -e "$ice/data/input/minio/warehouse" && -s "$ice/data/.fixture-archive.sha256" ]]
                    [[ -z ${FAIL_UP:-} ]] || exit 33
                else
                    [[ -f "$ice/data/input/minio/warehouse/seed" || -d "$ice/data/input/minio_data/warehouse" ]]
                    mkdir -p "$ice/data/input/pgdata/pg_wal" "$ice/data/input/minio_data/"{warehouse,.minio.sys} "$ice/data/output/spark-warehouse"
                    [[ -z ${FAIL_COLD:-} ]] || exit 34
                fi ;;
            run)
                AWS_ACCESS_KEY_ID=x AWS_SECRET_ACCESS_KEY=y ICEBERG_PREBAKE_RESTORED=1 sh "$ice/scripts/init-warehouse.sh" ;;
            exec)
                case "$*" in
                    *beeline*)
                        if [[ -n ${BAD_ROWS:-} || ($hit == 1 && -n ${FAIL_HIT_VERIFY:-}) ]]; then
                            printf 'dv_test_1w\t50000\t0\t16666\n'
                        else
                            printf 'dv_test_1w\t33334\t0\t0\n'
                        fi
                        [[ $* == *'test_iceberg_systable_unpartitioned.entries'* ]]
                        [[ $* == *'sales_by_date$partitions'* && $* == *'sale_date=2024-01-15'* ]]
                        printf 'systable_entries\t%s\n' "${SYSTABLE_ENTRIES:-11}"
                        printf 'sales_by_date\t2\t1\t%s\n' "${SALES_FILE_BYTES:-2100}"
                        printf 'complex_parquet_v2_schema_change\t15\t120\ntwo_partition\t5\t15\n'
                        [[ $* == *'lance.doris.predicate_pushdown'* ]]
                        printf 'lance_predicate\t%s\t66\n' "${LANCE_ROWS:-11}"
                        for blob in blob_basic blob_empty blob_all_null blob_descriptor_default; do
                            [[ $* == *"paimon.test_paimon_spark_blob.$blob"* ]]
                        done
                        printf 'blob_basic\t%s\nblob_empty\t0\nblob_all_null\t4\n' "${BLOB_ROWS:-39}"
                        if [[ -z ${MISSING_BLOB:-} ]]; then printf 'blob_descriptor_default\t3\n'; fi
                        for name in equality_delete_{par,orc}_{1,2,3} migrated_nested_without_name_mapping; do
                            printf 'multi_catalog\t%s\tfalse\n' "$name"
                        done ;;
                    *psql*) echo 1 ;;
                    *lance-rest:8080/health*|*'command -v trino'*) : ;;
                    */v1/namespaces/*) echo '{}' ;;
                    *) exit 95 ;;
                esac ;;
            *) exit 96 ;;
        esac ;;
    *) exit 97 ;;
esac
STUB
chmod +x "$sandbox/bin/"*

events="$sandbox/events"
log="$sandbox/run.log"
launch=(bash "$fixture/run-thirdparties-docker.sh" -c iceberg)
prebake=(bash "$ice/prebake.sh")
fail() { echo "FAIL: $*" >&2; tail -n 40 "$log" "$events" >&2; exit 1; }
ok() {
    : >"$events"
    "$@" >"$log" 2>&1 || fail "$*"
}
reject() {
    : >"$events"
    if "$@" >"$log" 2>&1; then fail "unexpected success: $*"; fi
}
seen() { grep -Fq -- "$1" "$events" || fail "missing $1"; }
absent() { if grep -Fq -- "$1" "$events"; then fail "unexpected $1"; fi; }
fallback() {
    ok "$@"
    [[ $(grep -c '^compose:0:up ' "$events") == 1 ]] || fail "cold build count"
    grep -q 'falling back to clean build' "$fixture/logs/start_iceberg.log" || fail "missing fallback"
    [[ ! -f data/partial ]] || fail "partial data reused"
    [[ -z $(find . -maxdepth 1 -name '.restore.*' -print -quit) ]] || fail "staging leak"
}

# Default/stop/preserve cannot hit a registry even if the caller leaked the internal flag.
export ICEBERG_PREBAKE_RESTORED=1
ok "${launch[@]}"
seen 'compose:0:up -d --wait'
absent 'pull '
touch data/keep
export THIRD_PARTY_PREBAKE_ENABLED=1 ICEBERG_CLEAN_RESET=1
ok "${launch[@]}" --stop
seen 'compose:0:down --remove-orphans'
absent '--volumes'
absent 'pull '
absent 'prepare-'
ok env ICEBERG_CLEAN_RESET=0 "${launch[@]}"
[[ -f data/keep ]]
absent 'pull '
reject env THIRD_PARTY_PREBAKE_ENABLED=bad "${launch[@]}"
absent 'compose:'
echo 'PASS default, stop, preserve, flag validation'

python3 - <<'PY'
from pathlib import Path
import prebake as p
import shutil, os
root = Path.cwd()
paths = [s for s in p.input_files(root) if s.startswith("scripts/") and s != "scripts/init-warehouse.sh"]
assert "scripts/create_preinstalled_scripts/paimon/run15.sql" in paths
assert paths == p.common.ordered(paths)
assert any(x.endswith(".sql") for x in paths)
assert any("/lance/" in x and x.endswith(".lance") for x in paths)
file_digest = p.file_hash(root, paths).hexdigest()
assert len(file_digest) == 64
other = Path(os.environ["sandbox"]) / "reverse"
for name in reversed(p.input_files(root)):
    (other / name).parent.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(root / name, other / name)
    os.utime(other / name, (100, 100))
assert p.file_hash(other, paths).hexdigest() == file_digest
def fp(base=other, image=p.postgres_image(), platform="linux/amd64"):
    return p.fingerprint(base, image, platform)
expected = fp(root)
assert len(expected) == 64 and expected == fp()
for name in ("README.md", "iceberg.env", "iceberg.yaml", "cache/fake", "scripts/entrypoint.sh"):
    (other / name).parent.mkdir(parents=True, exist_ok=True)
    (other / name).write_text("ignored")
os.environ["CONTAINER_UID"] = "ignored"
assert fp() == expected
for name in ["fixture-jars.manifest", "scripts/create_preinstalled_scripts/lance/run03_create_predicate_pushdown.sql",
             next(x for x in paths if "/lance/" in x and x.endswith(".lance"))]:
    (other / name).write_bytes(b"changed")
    assert fp() != expected
    shutil.copyfile(root / name, other / name)
assert fp(image="postgres@sha256:" + "a"*64) != expected
assert fp(platform="linux/arm64") != expected
for field in ["SNAPSHOT_FORMAT", "BUILDER_REVISION"]:
    setattr(p, field, 2)
    assert fp() != expected
    setattr(p, field, 1)
PY
fp=$(bash prebake.sh fingerprint)
echo 'PASS fingerprint determinism, ordering, invalidation and exclusions'

touch scripts/preinstalled_data/extra
reject "${prebake[@]}" export
grep -q 'untracked snapshot inputs' "$log"
absent 'compose:'
rm scripts/preinstalled_data/extra
reject env BAD_ROWS=1 "${prebake[@]}" export
grep -q 'expected row: dv_test_1w' "$log" || fail 'did not reject incomplete fixture'
absent 'push '
reject env SYSTABLE_ENTRIES=9 "${prebake[@]}" export
grep -Fq $'expected row: systable_entries\t11' "$log" || fail 'did not reject wrong Iceberg entries count'
absent 'push '
reject env SALES_FILE_BYTES=2092 "${prebake[@]}" export
grep -Fq $'expected row: sales_by_date\t2\t1\t2100' "$log" || fail 'did not reject wrong Paimon file size'
absent 'push '
reject env LANCE_ROWS=10 "${prebake[@]}" export
grep -Fq $'expected row: lance_predicate\t11\t66' "$log" || fail 'accepted missing Lance rows'
absent 'push '
reject env BLOB_ROWS=38 "${prebake[@]}" export
grep -Fq $'expected row: blob_basic\t39' "$log" || fail 'accepted truncated BLOB data'
absent 'push '
reject env MISSING_BLOB=1 "${prebake[@]}" export
grep -Fq $'expected row: blob_descriptor_default\t3' "$log" || fail 'accepted missing BLOB table'
absent 'push '
ok "${prebake[@]}" export --tag candidate-test
seen 'compose:0:up -d --wait spark-iceberg'
absent 'lance-rest:8080/health'
seen 'push '
echo 'PASS export scope, untracked rejection and false-green rejection'

ok "${launch[@]}"
seen 'create 0 create --pull=never locked-image-id /noop'
seen 'compose:1:up -d --wait'
seen 'prepare-jars'
seen 'lance-rest:8080/health'
seen 'mc stat minio/warehouse/lance/'
absent 'mc cp'
absent 'mc mirror'
[[ ! -e data/input/minio && -f data/input/pgdata/PG_VERSION ]]
ok env ICEBERG_CLEAN_RESET=0 "${launch[@]}"
seen 'compose:0:up -d --wait'
absent 'pull '
reject env MISSING_OBJECT=1 AWS_ACCESS_KEY_ID=x AWS_SECRET_ACCESS_KEY=y sh scripts/init-warehouse.sh
absent 'mc cp'
echo 'PASS exact hit, read-only mc and ordinary restart'

cp "$sandbox/image/manifest.json" "$sandbox/good.json"
for field in snapshot_sha256 postgres_image platform fingerprint schema_version builder_revision postgres_major fixture_archive_sha256 snapshot_size_bytes; do
    python3 - "$sandbox/image/manifest.json" "$field" <<'PY'
import sys, json, pathlib
p = pathlib.Path(sys.argv[1])
d = json.loads(p.read_text())
d[sys.argv[2]] = "broken"
p.write_text(json.dumps(d))
PY
    fallback "${launch[@]}"
    grep -q "manifest mismatch: $field" "$fixture/logs/start_iceberg.log"
    cp "$sandbox/good.json" "$sandbox/image/manifest.json"
done
python3 - <<'PY'
import tarfile, prebake, pathlib
p = pathlib.Path("missing.tar.gz")
with tarfile.open(p, "w:gz") as a:
    a.add("data/input/pgdata", arcname="input/pgdata")
try:
    prebake.check_archive(p)
except ValueError as e:
    assert "incomplete snapshot" in str(e)
else:
    raise AssertionError("accepted incomplete layout")
PY
fallback env ENGINE_PLATFORM=linux/arm64 "${launch[@]}"
absent 'pull '
fallback env ICEBERG_POSTGRES_IMAGE=postgres:14 "${launch[@]}"
absent 'pull '
fallback env BREAK_EXTRACT=1 "${launch[@]}"
reject env FAIL_CLEANUP=1 BREAK_EXTRACT=1 "${launch[@]}"
absent 'compose:0:up'
rm -rf .restore.*
echo 'PASS manifest drift, incompatible platform, layout, extract and cleanup errors'

export THIRD_PARTY_PREBAKE_USER=fixture
fallback "${launch[@]}"
absent 'login '
reject "${prebake[@]}" export
absent 'push '
export THIRD_PARTY_PREBAKE_PASSWORD
THIRD_PARTY_PREBAKE_PASSWORD=$(python3 -c 'import secrets; print(secrets.token_hex())')
ok env DOCKER_CONTEXT=other "${launch[@]}"
seen 'login '
seen 'compose:1:up '
[[ ! -d $(cat "$sandbox/auth-path") ]]
[[ $(cat "$original/config.json") == '{"credsStore":"offline-test"}' ]]
absent "$THIRD_PARTY_PREBAKE_PASSWORD"
unset THIRD_PARTY_PREBAKE_USER THIRD_PARTY_PREBAKE_PASSWORD
echo 'PASS scoped registry login, no helper, endpoint retained'

for fault in FAIL_UP FAIL_HIT_VERIFY; do
    fallback env "$fault=1" "${launch[@]}"
    seen 'compose:1:up'
    awk '/^compose:1:up/{hit=1} hit && /down --volumes/{wiped=1} /^compose:0:up/ && wiped {ok=1} END {exit !ok}' "$events" || fail 'cleanup order'
done
reject env BAD_ROWS=1 "${launch[@]}"
seen 'compose:0:up'
rm "$sandbox/published"
reject env FAIL_COLD=1 "${launch[@]}"
seen 'compose:0:up'
fallback "${launch[@]}"
echo 'PASS single fallback, failed cold build and final verification'

ok "${prebake[@]}" promote "$ref" "$fp"
seen 'push '
ok "${prebake[@]}" promote "$ref" "$fp"
absent 'push '
reject env REMOTE_DIGEST="sha256:$(printf '%064d' 2)" "${prebake[@]}" promote "$ref" "$fp"
grep -q 'immutable tag conflict' "$log"
absent 'push '
echo 'PASS immutable promotion, idempotence and conflict'

# One redacted summary per worker, regardless of the chosen path.
ok env ICEBERG_DATA_DIR="$ice/data" "${launch[@]}"
grep -Eq '^PREBAKE_SUMMARY component=iceberg result=hit fp=[0-9a-f]{12} restore_s=[0-9]+ up_s=[0-9]+ verify_s=[0-9]+ total_s=[0-9]+ reason=ok$' "$fixture/logs/start_iceberg.log"
fallback env FAIL_HIT_VERIFY=1 "${launch[@]}"
grep -Eq '^PREBAKE_SUMMARY component=iceberg result=fallback .* reason=verify_[0-9]+$' "$fixture/logs/start_iceberg.log"
ok env ICEBERG_CLEAN_RESET=0 "${launch[@]}"
grep -Eq '^PREBAKE_SUMMARY component=iceberg result=cold .* reason=preserve$' "$fixture/logs/start_iceberg.log"
. "$fixture/prebake-common.sh"
[[ $(prebake_repository iceberg) == tests/iceberg ]]
export THIRD_PARTY_PREBAKE_NAMESPACE=ns
[[ $(prebake_repository iceberg) == ns/iceberg ]]
[[ $(ICEBERG_PREBAKE_IMAGE_REPO=custom/ice prebake_repository iceberg) == custom/ice ]]
echo 'PASS summary and repository precedence'
