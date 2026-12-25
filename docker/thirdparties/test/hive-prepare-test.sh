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

set -euo pipefail
root="$(cd "$(dirname "$0")/.." && pwd)"
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
hive="$tmp/docker-compose/hive"
src="$root/docker-compose/hive"
scripts="$hive/scripts"
mkdir -p "$tmp/bin" "$scripts" "$tmp/objects"
cp "$root/juicefs-helpers.sh" "$tmp/"
cp "$src"/scripts/{fixture-lib,prepare-hive-data,prepare-hive-runtime,prepare-hive-baseline}.sh "$scripts/"
cp "$src/scripts/fixture_archives.py" "$scripts/"
cp -R "$src"/scripts/{bootstrap,auxlib} "$scripts/"
. "$scripts/fixture-lib.sh"

# An HTTP failure writes a body just like a failed download. No caller may publish it.
export HIVE_FIXTURE_URL_PREFIX="file://$tmp/objects" PATH="$tmp/bin:$PATH"
unset JUICEFS_THIRDPARTY_REPOSITORY_URL REPOSITORY_URL
export HIVE_BOOTSTRAP_GROUPS=common,hive2_only LOAD_PARALLEL=2
export REQUESTS="$tmp/requests"
cat >"$tmp/bin/curl" <<'EOF'
#!/usr/bin/env bash
set -eu
[[ $1 == -fsSL ]]
while [[ $1 != -o ]]; do shift; done
echo "$3" >>"$REQUESTS"
if [[ $3 == file://* && -f ${3#file://} ]]; then
    cp "${3#file://}" "$2"
else
    echo '404 Not Found' >"$2"
    exit 22
fi
EOF
chmod +x "$tmp/bin/curl"
echo bad >"$tmp/objects/bad"
for path in bad missing; do
    if hive_download_verified "$tmp/file.jar" "$(printf '%064d' 0)" "$HIVE_FIXTURE_URL_PREFIX/$path"; then
        exit 1
    fi
    [[ ! -e "$tmp/file.jar" && -z $(find "$tmp" -name 'file.jar.tmp.*') ]]
done

while read -r path _; do
    [[ $path == regression/* ]] || continue
    mkdir -p "$tmp/objects/${path%/*}"
    echo "$path" >"$tmp/objects/$path"
    echo "$path $(hive_sha256 "$tmp/objects/$path")"
done <"$src/fixture-jars.manifest" >"$hive/fixture-jars.manifest"
jfs="$tmp/objects/regression/datalake/thirdparty/juicefs"
mkdir -p "$jfs"
echo test >"$jfs/juicefs-hadoop-1.3.1.jar"
sed "s/^jfs_sha=.*/jfs_sha=$(hive_sha256 "$jfs/juicefs-hadoop-1.3.1.jar")/" \
    "$src/scripts/prepare-hive-runtime.sh" >"$scripts/prepare-hive-runtime.sh"
: >"$REQUESTS"
pids=()
for n in 1 2 3 4; do
    bash "$scripts/prepare-hive-runtime.sh" hive2 >"$tmp/dir$n" &
    pids+=("$!")
done
for pid in "${pids[@]}"; do wait "$pid"; done
dir=$(cat "$tmp/dir1")
[[ $(sort -u "$tmp"/dir? | wc -l) -eq 1 ]]
# The release fixture includes JSON SerDe, without the LZO extension.
{
    awk '/^regression\// {sub(/^.*\//, "", $1); print $1}' "$src/fixture-jars.manifest"
    echo juicefs-hadoop-1.3.1.jar
    echo json-serde-1.3.9-SNAPSHOT-jar-with-dependencies.jar
} | sort >"$tmp/expected-jars"
manifest_jars=$(wc -l <"$hive/fixture-jars.manifest")
expected_requests=$((manifest_jars + 1))
[[ $manifest_jars -gt 0 ]]
[[ $(wc -l <"$tmp/expected-jars") -eq $((expected_requests + 1)) ]]
diff -u "$tmp/expected-jars" <(cd "$dir" && printf '%s\n' *.jar | sort)
[[ -z $(find "$scripts/auxlib" -name '*.jar') ]]
[[ -z $(find "$hive/cache" -name '.auxlib.*') ]]
if command -v flock >/dev/null; then [[ $(wc -l <"$REQUESTS") -eq $expected_requests ]]; fi
echo "PASS: bad digest, HTTP 404 and concurrent auxlib preparation"

while read -r path _; do
    [[ $path == regression/* ]] || continue
    case "${path##*/}" in
        tpch1.db.tar.gz|tvf_data.tar.gz) name=${path##*/}; name=${name%.tar.gz} ;;
        test_data.tar.gz) name=test_data ;;
        *) name=data; if [[ $path == */test_tvf/* ]]; then name=tvf; fi ;;
    esac
    mkdir -p "$tmp/objects/${path%/*}" "$tmp/src/$name"
    echo "$path" >"$tmp/src/$name/input"
    tar -czf "$tmp/objects/$path" -C "$tmp/src" "$name"
    echo "$path $(hive_sha256 "$tmp/objects/$path")"
done <"$src/fixture-archives.manifest" >"$hive/fixture-archives.manifest"
mkdir -p "$scripts"/data/{multi_catalog/{test_complex_types,test_compress_partitioned,test_wide_table,logs1_parquet},tvf/{test_hdfs_tvf_compression,test_tvf},test/t}
tar -czf "$scripts/data/test/t/data.tar.gz" -C "$tmp/src" data
total_archives=$(wc -l <"$hive/fixture-archives.manifest")
hive3_only_archives=$(awk 'NF && $1 !~ /^#/' "$scripts/bootstrap/hive3_only.download_dir.list" | wc -l)
hive2_archives=$((total_archives - hive3_only_archives))
[[ $hive2_archives -gt 0 && $hive3_only_archives -gt 0 && $hive2_archives -lt $total_archives ]]
: >"$REQUESTS"
bash "$scripts/prepare-hive-data.sh"
[[ $(wc -l <"$REQUESTS") -eq $hive2_archives && -f "$scripts/data/test/t/data/input" ]]
while read -r rel; do
    [[ -n $rel && $rel != \#* ]] || continue
    suite=${rel#data/}
    suite=${suite%/data}
    if grep -Fq "$suite" "$REQUESTS"; then exit 1; fi
done <"$scripts/bootstrap/hive3_only.download_dir.list"
HIVE_BOOTSTRAP_GROUPS=common,hive3_only bash "$scripts/prepare-hive-data.sh"
[[ $(wc -l <"$REQUESTS") -eq $total_archives && -s "$scripts/data/multi_catalog/test_wide_table/data/input" ]]
echo "PASS: Hive2 skips hive3_only archives and Hive3 adds only the remaining archives"


# Each local tar owns exactly its data/ child. Existing suite sources stay put.
suite="$scripts/data/test/t"
for source in run.sh create.hql generate.script; do echo "$source" >"$suite/$source"; done
mkdir -p "$suite/data/student/old_partition"
touch "$suite/data/student/old_partition/stale"
mkdir -p "$tmp/local/data/student"
echo original >"$tmp/local/data/student/keep"
echo deleted >"$tmp/local/data/student/removed"
repack() { tar -czf "$suite/data.tar.gz" -C "$tmp/local" data; }
prepare() { bash "$scripts/prepare-hive-data.sh"; }
repack
prepare
if [[ -e "$suite/data/student/old_partition" ]]; then echo 'stale partition survived extraction' >&2; exit 1; fi
[[ -f "$suite/data/student/removed" ]]
rm "$tmp/local/data/student/removed"
echo current >"$tmp/local/data/student/keep"
repack
prepare
[[ ! -e "$suite/data/student/removed" ]]
for source in run.sh create.hql generate.script; do grep -qx "$source" "$suite/$source"; done
cp "$suite/data.tar.gz" "$tmp/valid.tar.gz"
reject_archive() {
    if HIVE_PREPARE_RUN_ID=failed prepare >"$tmp/rejected" 2>&1; then
        echo "accepted invalid archive: $1" >&2
        exit 1
    fi
    grep -qx current "$suite/data/student/keep"
    grep -qx run.sh "$suite/run.sh"
    [[ ! -e "$hive/cache/archives/local.ready" ]]
}
printf invalid >"$suite/data.tar.gz"
reject_archive broken
for kind in wrong-root absolute escape symlink hardlink fifo; do
    python3 - "$suite/data.tar.gz" "$kind" <<'PY'
import sys
import tarfile
path, kind = sys.argv[1:]
with tarfile.open(path, 'w:gz') as tf:
    tf.addfile(tarfile.TarInfo('data/first'))
    name = {'wrong-root': 'run.sh', 'absolute': '/data/outside',
            'escape': 'data/../run.sh'}.get(kind, 'data/link')
    entry = tarfile.TarInfo(name)
    if kind in ('symlink', 'hardlink'):
        entry.type = tarfile.SYMTYPE if kind == 'symlink' else tarfile.LNKTYPE
        entry.linkname = 'data/first'
    if kind == 'fifo':
        entry.type = tarfile.FIFOTYPE
    tf.addfile(entry)
PY
    reject_archive "$kind"
done
cp "$tmp/valid.tar.gz" "$suite/data.tar.gz"
# Inject failure after the old tree was moved, not just before extraction.
python3 - "$scripts" "$suite" <<'PY'
from pathlib import Path
import sys
from unittest.mock import patch
sys.path.insert(0, sys.argv[1])
import fixture_archives as f

suite = Path(sys.argv[2])
rename = Path.rename

def fail_publish(path, dest):
    if path.name == "data" and dest == suite / "data":
        raise OSError("injected publish failure")
    return rename(path, dest)

with patch.object(Path, "rename", fail_publish):
    try:
        f.prepare_local(suite / "data.tar.gz")
    except OSError as exc:
        assert "injected publish failure" in str(exc)
    else:
        raise AssertionError("publish failure was ignored")
assert (suite / "data/student/keep").read_text().strip() == "current"
assert not list(suite.glob(".hive-extract-*"))
PY
git -C "$hive" init -q
echo tracked >"$suite/data/protected"
git -C "$hive" add -f scripts/data/test/t/data/protected
reject_archive tracked
grep -qx tracked "$suite/data/protected"
git -C "$hive" rm --cached -q scripts/data/test/t/data/protected
touch "$scripts/tpch1.db/old_partition"
: >"$REQUESTS"
HIVE_PREBAKE_BUILD=1 prepare
[[ ! -e "$scripts/tpch1.db/old_partition" && $(wc -l <"$REQUESTS") -eq $hive2_archives ]]
cmp "$suite/data.tar.gz" "$tmp/valid.tar.gz"
echo "PASS: clean local data, rejected unsafe archives, tracked paths and fresh export inputs"

export HIVE_BASELINE_VERSION=fixture HIVE_BASELINE_TARBALL_CACHE="$tmp/baseline"
name=hive3-baseline-fixture
path="regression/datalake/pipeline_data/hive_baseline/$name.tar.gz"
tree="$tmp/baseline/$name"
mkdir -p "$tmp/objects/${path%/*}" "$tmp/base"/{namenode/current,datanode/current,pgdata,state}
echo 1 | tee "$tmp/base"/{namenode/current/VERSION,datanode/current/VERSION,pgdata/PG_VERSION} >/dev/null
tar -czf "$tmp/objects/$path" -C "$tmp/base" namenode datanode pgdata state
sha=$(hive_sha256 "$tmp/objects/$path")
echo "$path $sha" >"$hive/fixture-baselines.manifest"
baseline=(bash "$scripts/prepare-hive-baseline.sh" hive3)
"${baseline[@]}"
grep -Fx "sha256=$sha" "$tree/.extract.ready"
grep -Fx 'version=fixture' "$tree/.extract.ready"
grep -Fx 'format=1' "$tree/.extract.ready"
printf '#!/bin/sh\nexit 99\n' >"$tmp/bin/tar"
chmod +x "$tmp/bin/tar"
"${baseline[@]}"
rm "$tmp/bin/tar"
echo format=0 >"$tree/.extract.ready"
echo corrupt >"$tmp/objects/$path"
rm "$tree.tar.gz"
if "${baseline[@]}"; then exit 1; fi
[[ ! -e "$tree.tar.gz" && -z $(find "$tmp/baseline" -name '*.tmp.*') ]]
# Even a pinned archive may be malformed or have an incomplete volume layout.
for invalid in malformed incomplete; do
    if [[ $invalid == incomplete ]]; then
        tar -czf "$tmp/objects/$path" -C "$tmp/base" namenode datanode pgdata
    fi
    echo "$path $(hive_sha256 "$tmp/objects/$path")" >"$hive/fixture-baselines.manifest"
    if "${baseline[@]}"; then exit 1; fi
    [[ -z $(find "$tmp/baseline" -name '*.tmp.*') ]]
    grep -Fxq format=0 "$tree/.extract.ready"
done
echo "PASS: baseline cache hit without tar, stale marker, corrupt archive and incomplete tree"
