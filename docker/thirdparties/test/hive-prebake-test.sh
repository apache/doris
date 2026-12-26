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

# Exercise the real registry client, launcher and manifest checks with a tiny
# test repository and a recording Docker CLI. No daemon or network required.
set -euo pipefail
root=$(cd "$(dirname "$0")/.." && pwd)
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
export PYTHONDONTWRITEBYTECODE=1
unset THIRD_PARTY_PREBAKE_USER THIRD_PARTY_PREBAKE_PASSWORD DOCKER_CONTEXT DOCKER_DEFAULT_PLATFORM
unset ICEBERG_PREBAKE_IMAGE_REPO HIVE2_PREBAKE_IMAGE_REPO HIVE3_PREBAKE_IMAGE_REPO
unset HIVE_HOST_ALIAS HIVE_BOOTSTRAP_GROUPS FS_PORT enablePaimonHms ICEBERG_POSTGRES_IMAGE
hive2_fp=$(python3 "$root/docker-compose/hive/prebake.py" fingerprint hive2)
hive3_fp=$(python3 "$root/docker-compose/hive/prebake.py" fingerprint hive3)
for component_fp in "$hive2_fp" "$hive3_fp"; do
    [[ $component_fp =~ ^[0-9a-f]{64}$ ]]
done
[[ $(python3 "$root/docker-compose/hive/prebake.py" fingerprint hive2) == "$hive2_fp" ]]
[[ $(python3 "$root/docker-compose/hive/prebake.py" fingerprint hive3) == "$hive3_fp" ]]
[[ $hive2_fp != "$hive3_fp" ]]
export HIVE_HOST_ALIAS=localhost IP_HOST=127.0.0.1 CONTAINER_UID=ci-
export HIVE_SHARED_ID=isolated MINIO_API_PORT=9001 JFS_CLUSTER_META=redis://localhost:6379/0
export THIRD_PARTY_PREBAKE_REGISTRY=registry.invalid THIRD_PARTY_PREBAKE_ENABLED=1
export THIRD_PARTY_PREBAKE_IMAGE_REPO=legacy/ice
unset THIRD_PARTY_PREBAKE_NAMESPACE
. "$root/prebake-common.sh"
[[ $(prebake_repository iceberg) == legacy/ice ]]
if prebake_repository hive3 || prebake_repository hive2; then exit 1; fi
export THIRD_PARTY_PREBAKE_NAMESPACE=snapshots
for component in hive2 hive3 iceberg; do
    [[ $(prebake_repository "$component") == "snapshots/$component" ]]
done
[[ $(HIVE2_PREBAKE_IMAGE_REPO=custom/two prebake_repository hive2) == custom/two ]]
[[ $(HIVE3_PREBAKE_IMAGE_REPO=custom/three prebake_repository hive3) == custom/three ]]
[[ $(ICEBERG_PREBAKE_IMAGE_REPO=custom/ice prebake_repository iceberg) == custom/ice ]]
iceberg_fp=$(python3 "$root/docker-compose/iceberg/prebake.py" fingerprint)
[[ $iceberg_fp =~ ^[0-9a-f]{64}$ ]]
[[ $(python3 "$root/docker-compose/iceberg/prebake.py" fingerprint) == "$iceberg_fp" ]]
[[ $(grep -Ec '^(export )?CONTAINER_UID="doris--"$' "$root/custom_settings.env") == 1 ]]
if grep -q 'CONTAINER_UID=' "$root"/docker-compose/hive/hive-?x_settings.env; then exit 1; fi
(
    auth=""
    timeout() { echo "$*"; }
    unset THIRD_PARTY_PREBAKE_LOGIN_TIMEOUT THIRD_PARTY_PREBAKE_PULL_TIMEOUT THIRD_PARTY_PREBAKE_PUSH_TIMEOUT
    [[ $(registry login) == *'--kill-after=10s 60 docker login' ]]
    [[ $(registry pull) == *'--kill-after=10s 900 docker pull' ]]
    [[ $(registry push) == *'--kill-after=10s 3600 docker push' ]]
    [[ $(THIRD_PARTY_PREBAKE_PUSH_TIMEOUT=17 registry push) == *'--kill-after=10s 17 docker push' ]]
)
echo "PASS: CI defaults, timeouts, repository precedence and deterministic fingerprints"

cd "$tmp"
mkdir -p docker-compose/hive bin
cp "$root"/{run-thirdparties-docker.sh,docker-command.sh,docker-health.sh,custom_settings.env,juicefs-helpers.sh,prebake-common.*} .
(cd "$root" && git ls-files -z docker-compose/hive | tar --null -T - -cf -) | tar -xf -
hive="$tmp/docker-compose/hive"
export DOCKER_HOST="unix://$tmp/fake.sock" EVENTS="$tmp/events" ARTIFACTS="$tmp/images"
for n in 2 3; do
    # The external CI wrapper uses a stack-local empty prefix.
    echo 'if [[ ${FUNCNAME[1]:-} == start_hive_stack ]]; then local -x CONTAINER_UID=""; fi' >>"$hive/hive-${n}x_settings.env"
done
echo 'echo ./cache' >"$hive/scripts/prepare-hive-runtime.sh"
echo 'echo "RAW $HIVE_BOOTSTRAP_GROUPS" >>"$EVENTS"' >"$hive/scripts/prepare-hive-data.sh"
echo 'echo "BASELINE $1" >>"$EVENTS"; test "${BASELINE_OK:-0}" == 1' >"$hive/scripts/prepare-hive-baseline.sh"
git init -q
git add -f docker-compose/hive
git -c user.name=Fixture -c user.email=test@example.invalid -c commit.gpgsign=false commit -qm fixture

(
    cd "$hive"
    python3 - <<'PY'
import os
from pathlib import Path
import prebake as p
def fp(v):
    return p.identity(v)["fingerprint"]
h2, h3 = fp("hive2"), fp("hive3")
assert h2 != h3 and len(h2) == len(h3) == 64
hive3_only_downloads = set(p.lines("scripts/bootstrap/hive3_only.download_dir.list"))
hive2_only_downloads = (set(p.lines("scripts/bootstrap/hive2_only.download_dir.list"))
                        if Path("scripts/bootstrap/hive2_only.download_dir.list").is_file() else set())
expected_h2_archives = len(p.OSS_TARGETS - hive3_only_downloads)
expected_h3_archives = len(p.OSS_TARGETS - hive2_only_downloads)
assert len(p.inputs("hive2")[1]) == expected_h2_archives
assert len(p.inputs("hive3")[1]) == expected_h3_archives
assert expected_h2_archives > 0 and expected_h3_archives > 0
os.environ.update(CONTAINER_UID="another-", IP_HOST="other", PG_PORT="9999")
extra = Path("scripts/data/default/ignored/data/file.orc")
extra.parent.mkdir(parents=True)
extra.write_bytes(b"not an input")
untracked = Path("scripts/data/test/hive_test/untracked.hql")
untracked.write_text("select 1")
assert (h2, h3) == (fp("hive2"), fp("hive3"))
try:
    p.clean("hive3")
except ValueError as e:
    assert "untracked snapshot inputs" in str(e)
else:
    raise AssertionError("the producer accepted an untracked source")
untracked.unlink()
extra.unlink()
extra.parent.rmdir()
extra.parent.parent.rmdir()
suite = Path("scripts/data/default/student")
managed = suite / "data/student"
managed.mkdir(parents=True)
(managed / "old_partition").touch()
p.clean("hive3")
for name in ("loose.csv", "nested/run.sh"):
    dirty = suite / name
    dirty.parent.mkdir(exist_ok=True)
    dirty.touch()
    try:
        p.clean("hive3")
    except ValueError as e:
        assert "unmanaged Hive fixture" in str(e)
    else:
        raise AssertionError(f"accepted {name}")
    dirty.unlink()
    if name == "nested/run.sh":
        dirty.parent.rmdir()
p.clean("hive2")
assert (h2, h3) == (fp("hive2"), fp("hive3"))
for name, effect in [("scripts/data/multi_catalog/test_wide_table/run.sh", (False, True)),
                     ("scripts/data/multi_catalog/logs1_parquet/create_table.hql", (False, True)),
                     ("scripts/create_preinstalled_scripts/run67.hql", (True, False)),
                     ("scripts/preinstalled_data/data_case/partial_update/update.csv", (True, True)),
                     ("scripts/data/test/hive_test/run.sh", (True, True))]:
    path = Path(name)
    saved = path.read_bytes()
    path.write_bytes(saved+b"\n")
    assert (h2 != fp("hive2"), h3 != fp("hive3")) == effect
    path.write_bytes(saved)
path = Path(p.ARCHIVES)
saved = path.read_text()
path.write_text("\n".join(x.split()[0]+" "+"0"*64 if "test_wide_table" in x else x for x in saved.splitlines())+"\n")
assert h2 == fp("hive2") and h3 != fp("hive3")
# Adding an archive registered in OSS_TARGETS is accepted; unknown, duplicate, or missing targets fail.
extra_entry = "regression/datalake/pipeline_data/multi_catalog/extra_fixture/data.tar.gz " + "1" * 64 + "\n"
extra_target = "data/multi_catalog/extra_fixture/data"
h3_list = Path("scripts/bootstrap/hive3_only.download_dir.list")
saved_h3_list = h3_list.read_text()
try:
    # Duplicate entry replacing tpch1.db must fail even though total line count matches.
    dup_lines = [next(line for line in saved.splitlines() if "tvf_data.tar.gz" in line)
                 if "tpch1.db.tar.gz" in line else line for line in saved.splitlines()]
    path.write_text("\n".join(dup_lines) + "\n")
    for version in ("hive2", "hive3"):
        try:
            p.inputs(version)
        except ValueError as e:
            assert "duplicate Hive fixture archive" in str(e)
        else:
            raise AssertionError(f"accepted duplicate archive for {version}")
    # Missing target must fail.
    path.write_text("\n".join(line for line in saved.splitlines() if "tpch1.db.tar.gz" not in line) + "\n")
    for version in ("hive2", "hive3"):
        try:
            p.inputs(version)
        except ValueError as e:
            assert "unexpected Hive fixture archives" in str(e)
        else:
            raise AssertionError(f"accepted missing archive for {version}")
    # Excluding a root-level archive like tpch1.db must resolve cleanly without misreporting.
    path.write_text(saved)
    h3_list.write_text(saved_h3_list.rstrip("\n") + "\ntpch1.db\n")
    assert len(p.inputs("hive2")[1]) == expected_h2_archives - 1
    assert len(p.inputs("hive3")[1]) == expected_h3_archives
    h3_list.write_text(saved_h3_list)
    # Wrong object prefix must fail even if the basename matches OSS_TARGETS.
    path.write_text(saved.replace("regression/datalake/pipeline_data/tpch1.db.tar.gz",
                                  "review-fixture/pipeline_data/tpch1.db.tar.gz"))
    for version in ("hive2", "hive3"):
        try:
            p.inputs(version)
        except ValueError as e:
            assert "unexpected Hive archive path" in str(e)
        else:
            raise AssertionError(f"accepted wrong archive prefix for {version}")
    # Unknown target outside OSS_TARGETS must fail until registered in OSS_TARGETS.
    path.write_text(saved + extra_entry)
    for version in ("hive2", "hive3"):
        try:
            p.inputs(version)
        except ValueError as e:
            assert "unknown Hive fixture archive target" in str(e)
        else:
            raise AssertionError(f"accepted unknown archive target for {version}")
    p.OSS_TARGETS.add(extra_target)
    assert len(p.inputs("hive2")[1]) == expected_h2_archives + 1
    assert len(p.inputs("hive3")[1]) == expected_h3_archives + 1
    assert fp("hive2") != h2 and fp("hive3") != h3
finally:
    p.OSS_TARGETS.discard(extra_target)
    h3_list.write_text(saved_h3_list)
    path.write_text(saved)
os.environ["FS_PORT"]="7777"
assert fp("hive2") != h2
PY
)
echo 'PASS: tracked source inputs, version isolation, archive selection and runtime exclusions'
for invalid in 'hdfs://other:8320/warehouse' 'ci-machine' 'password=example'; do
    if printf '["SDS", "", "%s"]\n' "$invalid" | FS_PORT=8320 python3 "$hive/prebake.py" audit hive3 2>"$tmp/audit"; then exit 1; fi
    grep -Eq 'producer identity|credential-bearing|nonportable HDFS' "$tmp/audit"
    if grep -Fq "$invalid" "$tmp/audit"; then exit 1; fi
done

# Exercise the actual state comparison on a consumer without raw data.
(
    sed -e "s|/mnt/scripts|$hive/scripts|g" -e "s|/mnt/fixture-archives.manifest|$hive/fixture-archives.manifest|g" \
        "$hive/scripts/hive-module-lib.sh" >"$tmp/module.sh"
    export HIVE_STATE_DIR="$tmp/state" LOAD_PARALLEL=2 HIVE_BOOTSTRAP_GROUPS=common,hive2_only
    . "$tmp/module.sh"
    touch "$HIVE_STATE_DIR/source-hashes-v1"
    for module in $(normalize_hive_modules all); do
        if [[ $module == preinstalled_hql ]]; then
            for hql in "$hive"/scripts/create_preinstalled_scripts/*.hql; do
                calc_preinstalled_hql_sha "$hql" >"$(preinstalled_hql_state_file "create_preinstalled_scripts/${hql##*/}")"
            done
        else
            mark_module_refreshed "$module"
        fi
        if module_needs_refresh "$module"; then exit 1; fi
        echo "HIVE_MODULE_CURRENT module=$module"
    done
    # Only the source-level run.sh may be discovered, never one in generated data.
    mkdir -p "$tmp/module/suite/data/nested"
    echo 'exit 82' >"$tmp/module/suite/data/nested/run.sh"
    echo 'exit 0' >"$tmp/module/suite/run.sh"
    refresh_run_scripts_in_dir "$tmp/module"
    [[ $LAST_REFRESH_DETAIL == run_sh=1 ]]
    echo stale >"$HIVE_STATE_DIR/modules/test.sha"
    module_needs_refresh test
)
for version in hive2 hive3; do
    mkdir -p "$ARTIFACTS/$version"
    echo verified >"$ARTIFACTS/$version/snapshot.tar.gz"
    python3 "$hive/prebake.py" manifest "$version" "$ARTIFACTS/$version" 9.5 999:999
done
export DIGEST="sha256:$(printf '%064d' 1)"
cat >bin/docker <<'STUB'
#!/usr/bin/env bash
set -eu
echo "$*" >>"$EVENTS"
case "$1" in
    info)
        if [[ $* == *ServerVersion* ]]; then echo 29.9.3; else echo '["name=rootless"]'; fi ;;
    version) echo linux/amd64 ;;
    pull)
        if [[ -n ${PULL_PID:-} ]]; then
            if [[ $2 == */hive3:* ]]; then
                echo "$$" >"$PULL_PID"
                exec sleep 30
            fi
            # Fail Hive2 only once Hive3 is inside the real timeout wrapper.
            for i in {1..200}; do
                if [[ -s $PULL_PID ]]; then exit 70; fi
                sleep 0.05
            done
            exit 82
        fi
        if [[ $2 == */hive3:* && ${MISS_THREE:-} ]]; then echo 'manifest unknown'; exit 1; fi
        if [[ $2 == */hive2:* && ${MISS_TWO:-} ]]; then echo 'manifest unknown'; exit 1; fi
        if [[ $2 != *@* && ${NO_TAG:-} && ! -f "$ARTIFACTS/pushed" ]]; then echo 'manifest unknown'; exit 1; fi
        if [[ -n ${ABORT:-} ]]; then exit "$ABORT"; fi
        echo "Digest: ${OTHER_DIGEST:-$DIGEST}" ;;
    tag) ;;
    push) touch "$ARTIFACTS/pushed" ;;
    image) if [[ $* == */hive2@* ]]; then echo hive2; else echo hive3; fi ;;
    create) echo hive3 ;;
    cp) cp "$ARTIFACTS/hive3/${2##*/}" "$3" ;;
    rm) ;;
    volume)
        if [[ $2 == ls ]]; then
            for v in hive2 hive3; do printf '%s\n' isolated-$v-{namenode,datanode,pgdata,state}; done
        fi ;;
    ps) echo ci-mysql_57 ;;
    run)
        case "$*" in
            *"source=${MYSQL_SENTINEL%/*},target=/fixture"*) rm -f "$MYSQL_SENTINEL" ;;
            *'id -u postgres'*) echo '999:999 9.5' ;;
            *'cat /snapshot/manifest.json'*)
                if [[ -n ${NO_MOUNT:-} ]]; then
                    cidfile="" prev=""
                    for arg in "$@"; do
                        if [[ $prev == --cidfile ]]; then cidfile=$arg; break; fi
                        prev=$arg
                    done
                    [[ -n $cidfile && ! -e $cidfile ]] || exit 98
                    printf '%s\n' cafebabedeadbeef0001 >"$cidfile"
                    exit 125
                fi
                version=hive3
                if [[ $* == *source=hive2,* ]]; then version=hive2; fi
                cat "$ARTIFACTS/$version/manifest.json" ;;
            *'sha256sum -c'*)
                if [[ $* == *source=hive2,* ]]; then v=hive2; else v=hive3; fi
                [[ $(sha256sum "$ARTIFACTS/$v/snapshot.tar.gz" | cut -d' ' -f1) == "${!#}" ]] ;;
            *'pg_controldata'*) echo "Database cluster state: shut down" ;;
            *'tar --numeric-owner'*) [[ -z ${PARTIAL:-} ]] || exit 13 ;;
        esac ;;
    compose) ;;
    inspect)
        if [[ $* == *cafebabedeadbeef0001* ]]; then
            echo 'created|image mounts unsupported'
        else
            echo running:healthy
        fi ;;
    exec)
        case "$*" in
            *module_needs_refresh*) [[ -z ${BAD_STATE:-} ]] || exit 1 ;;
            *psql*) echo '15|280|100' ;;
            *'fsck /'*) printf 'Status: HEALTHY\n Total blocks (validated): 3030\n' ;;
            *clusterID*) echo CID-test ;;
            *beeline*) printf 'fixture\t1\taaa\nview\tbill_code1\nday\t2000-01-01\npartition\t1\nwide\t1\nlogs\tx\ntiny\t1\nhive_recursive_directories_table\n'
                       for i in {0..4}; do printf 'region\t%s\n' "$i"; done ;;
        esac ;;
    *) exit 91 ;;
esac
STUB
cat >bin/juicefs <<'STUB'
#!/usr/bin/env bash
echo "JFS $1" >>"$EVENTS"
[[ $1 != status ]]
STUB
chmod +x bin/docker bin/juicefs
mkdir -p docker-compose/mysql/data
touch docker-compose/mysql/mysql-5.7.yaml.tpl docker-compose/mysql/mysql-5.7.env
export MYSQL_SENTINEL="$tmp/docker-compose/mysql/data/sentinel" JFS_BUCKET_DIR="$tmp/bucket"
export PATH="$tmp/bin:$PATH"
run() {
    : >"$EVENTS"
    bash ./run-thirdparties-docker.sh -c "$1" --load-parallel 2 --hive-mode "${2:-rebuild}" --hive-modules all >"$tmp/launch.log" 2>&1
}
# Container cleanup is optional. Cancelling pending pulls is unconditional.
for cleanup in 0 1; do
    pid_file="$tmp/pull-$cleanup.pid"
    if PULL_PID="$pid_file" START_CLEANUP_ON_FAILURE=$cleanup run hive2,hive3; then
        echo 'FAIL: ignored a failed sibling' >&2
        exit 1
    fi
    grep -q "component 'hive2' failed with exit code 70" "$tmp/launch.log"
    pid=$(<"$pid_file")
    for i in {1..20}; do
        if ! kill -0 "$pid" 2>/dev/null; then break; fi
        sleep 0.05
    done
    if kill -0 "$pid" 2>/dev/null; then
        kill -TERM "$pid" 2>/dev/null || true
        echo "FAIL: registry pull survived launcher failure (cleanup=$cleanup)" >&2
        exit 1
    fi
done
echo 'PASS: pending registry pulls stop with the failed launch'

# A stale OSS baseline cannot prove that static HDFS directories are current.
for mode in rebuild refresh; do
    MISS_THREE=1 BASELINE_OK=1 run hive3 "$mode"
    if grep -q '^BASELINE ' "$EVENTS"; then echo "stale baseline used in $mode" >&2; exit 1; fi
    [[ $(grep -c 'init-hive-baseline.sh' "$EVENTS") == 1 ]]
    [[ $(grep -c 'refresh-hive-modules.sh' "$EVENTS") == 1 ]]
    grep -q 'component=hive3 result=fallback' logs/start_hive3.log
done
THIRD_PARTY_PREBAKE_ENABLED=0 BASELINE_OK=1 run hive3 refresh
grep -qx 'BASELINE hive3' "$EVENTS"
if grep -Eq '^pull |init-hive-baseline.sh' "$EVENTS"; then exit 1; fi
grep -q 'refresh-hive-modules.sh' "$EVENTS"
echo 'PASS: both snapshot misses initialize HDFS, traditional refresh uses baseline'

# The producer uses the ordinary rebuild launcher. Use the real settings
# default here, not the Redis override used to isolate the other cases.
(
    unset JFS_CLUSTER_META
    for version in hive2 hive3; do
        touch "$MYSQL_SENTINEL"
        THIRD_PARTY_PREBAKE_ENABLED=0 HIVE_PREBAKE_BUILD=1 run "$version"
        [[ -e "$MYSQL_SENTINEL" ]] || { echo "export reset MySQL data" >&2; exit 1; }
        if grep -Eq '/mysql/|^JFS ' "$EVENTS"; then exit 1; fi
        grep -q 'init-hive-baseline.sh' "$EVENTS"
    done
    THIRD_PARTY_PREBAKE_ENABLED=0 HIVE_PREBAKE_BUILD=1 run mysql,hive3
    [[ ! -e "$MYSQL_SENTINEL" ]]
    grep -q '/mysql/.* up ' "$EVENTS"
    if grep -q '^JFS ' "$EVENTS"; then exit 1; fi

    for enabled in 0 1; do
        THIRD_PARTY_PREBAKE_ENABLED=$enabled run hive3
        grep -q '/mysql/.* up ' "$EVENTS"
        grep -qx 'JFS format' "$EVENTS"
    done
    grep -q 'component=hive3 result=hit' logs/start_hive3.log
)
echo 'PASS: export isolates MySQL and JuiceFS, explicit and consumer dependencies preserved'

for args in '--stop' '--hive-mode fast' '--no-load-data --hive-mode rebuild' '--hive-modules test'; do
    : >"$EVENTS"
    read -ra options <<<"$args"
    bash ./run-thirdparties-docker.sh -c hive3 "${options[@]}" >"$tmp/launch.log" 2>&1
    if grep -q '^pull ' "$EVENTS"; then exit 1; fi
done
bash ./run-thirdparties-docker.sh -c hive3 --hive-mode refresh >"$tmp/launch.log" 2>&1
grep -q '^PREBAKE_SUMMARY component=hive3 result=hit ' logs/start_hive3.log
run hive2,hive3
for version in hive2 hive3; do
    grep -q "^PREBAKE_SUMMARY component=$version result=hit " "logs/start_$version.log"
    grep -q "inspect .* $version-metastore$" "$EVENTS"
done
if grep -Eq '^(RAW|BASELINE)|init-hive-baseline.sh|refresh-hive-modules.sh' "$EVENTS"; then exit 1; fi
MISS_TWO=1 run hive2,hive3
grep -q 'component=hive3 result=hit' logs/start_hive3.log
grep -q 'component=hive2 result=fallback' logs/start_hive2.log
[[ $(grep -c '^RAW ' "$EVENTS") == 1 ]]
grep -Fxq 'RAW common,hive2_only' "$EVENTS"
MISS_THREE=1 BASELINE_OK=1 run hive2,hive3
grep -q 'component=hive2 result=hit' logs/start_hive2.log
grep -q 'component=hive3 result=fallback' logs/start_hive3.log
grep -Fxq 'RAW common,hive3_only' "$EVENTS"
[[ $(grep -c '^RAW ' "$EVENTS") == 1 ]]
if grep -q '^BASELINE ' "$EVENTS"; then exit 1; fi
NO_MOUNT=1 run hive3
grep -q 'Snapshot transport: docker cp' logs/start_hive3.log
grep -q 'Removing leftover ephemeral container cafebabedead (created|image mounts unsupported)' logs/start_hive3.log
grep -qx 'rm -fv cafebabedeadbeef0001' "$EVENTS"
grep -q '^create --pull=never hive3 /noop' "$EVENTS"
echo 'PASS: rebuild hits, CI names, no raw work, mixed miss and docker cp fallback'

fallback() {
    run hive3
    grep -q 'component=hive3 result=fallback' logs/start_hive3.log
    for suffix in namenode datanode pgdata state; do
        [[ $(grep -c "^volume rm isolated-hive3-$suffix" "$EVENTS") == 2 ]]
    done
    if grep -q '^BASELINE ' "$EVENTS"; then exit 1; fi
    for key in '^RAW ' init-hive-baseline.sh refresh-hive-modules.sh; do
        [[ $(grep -c "$key" "$EVENTS") == 1 ]]
    done
}
cp "$ARTIFACTS/hive3/manifest.json" "$tmp/good"
echo '{}' >"$ARTIFACTS/hive3/manifest.json"
fallback
cp "$tmp/good" "$ARTIFACTS/hive3/manifest.json"
echo tampered >"$ARTIFACTS/hive3/snapshot.tar.gz"
fallback
echo verified >"$ARTIFACTS/hive3/snapshot.tar.gz"
PARTIAL=1 fallback
BASELINE_OK=1 PARTIAL=1 fallback
if BAD_STATE=1 BASELINE_OK=1 run hive3; then exit 1; fi
[[ $(grep -c 'init-hive-baseline.sh' "$EVENTS") == 1 ]]
for code in 70 130 143; do
    if ABORT=$code run hive3; then exit 1; fi
    if grep -Eq '^(RAW|BASELINE)' "$EVENTS"; then exit 1; fi
done
echo 'PASS: bad manifest, bad SHA, partial copies, fatal status and bounded fallback'

ref="$THIRD_PARTY_PREBAKE_REGISTRY/snapshots/hive3@$DIGEST"
fp=$(bash "$hive/prebake.sh" fingerprint hive3)
promote=(bash "$hive/prebake.sh" promote hive3 "$ref" "$fp")
: >"$EVENTS"
NO_TAG=1 "${promote[@]}"
"${promote[@]}"
if OTHER_DIGEST="sha256:$(printf '%064d' 2)" "${promote[@]}"; then exit 1; fi
[[ $(grep -c '^push ' "$EVENTS") == 1 ]]
echo 'PASS: promotion, idempotence and immutable conflict'
