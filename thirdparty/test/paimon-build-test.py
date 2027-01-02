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

"""Run with python3 thirdparty/test/paimon-build-test.py; no Rust downloads required."""

import hashlib
import os
from pathlib import Path
import re
import subprocess
import tarfile
import tempfile
import unittest


ROOT = Path(__file__).resolve().parents[2]


class PaimonBuildTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.work = Path(self.temp.name)
        self.env = dict(os.environ)
        for key in ("CARGO", "CARGO_NET_OFFLINE", "RUSTUP_TOOLCHAIN", "PAIMON_RUST_CBINDGEN"):
            self.env.pop(key, None)

    def write(self, name, text=""):
        path = self.work / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)
        return path

    def executable(self, name, text):
        path = self.write(name, "#!/bin/bash\nset -e\n" + text)
        path.chmod(0o755)
        return path

    def run_bash(self, script):
        return subprocess.run(["bash", "-ec", script], env=self.env,
                              cwd=str(self.work), universal_newlines=True,
                              stdout=subprocess.PIPE, stderr=subprocess.PIPE)

    def test_build_sh_prepares_only_sources_before_cmake(self):
        script = (ROOT / "build.sh").read_text()
        gate = script[script.index("# Prepare sources only."):
                      script.index("stage_webroot() {")]
        fake_home = self.work / "doris_home"
        ext_tp = self.work / "ext_tp"
        (ext_tp / "src").mkdir(parents=True, exist_ok=True)
        self.executable("doris_home/thirdparty/download-thirdparty.sh",
                        'printf "src=%s args=%s\\n" "${DORIS_TP_SOURCE_DIR:-}" "$*" > "$DOWNLOAD_LOG"\n')
        self.env.update(DORIS_HOME=str(fake_home), DORIS_THIRDPARTY=str(ext_tp),
                        DOWNLOAD_LOG=str(self.work / "download.log"))
        result = self.run_bash(gate)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual((self.work / "download.log").read_text().strip(),
                         f"src={ext_tp}/src args=--ensure")

    def test_java_codegen_builds_local_targets_with_shared_sources(self):
        self.write("repo/generated-source.sh", (ROOT / "generated-source.sh").read_text())
        self.executable("repo/thirdparty/download-thirdparty.sh",
                        'test "$1" = --ensure-java && test "$DORIS_TP_SOURCE_DIR" = "$DORIS_THIRDPARTY/src"')
        cmake = self.executable("bin/cmake", 'printf "%s\\n" "$@" >> "$CMAKE_LOG"')
        log = self.work / "cmake.log"
        shared = self.work / "shared"
        for tool in ("thrift", "protoc"):
            self.executable(f"shared/installed/bin/{tool}", "exit 91")
        self.env.update(DORIS_THIRDPARTY=str(shared), CMAKE_CMD=str(cmake),
                        CMAKE_LOG=str(log), GENERATOR="Ninja")
        result = self.run_bash("bash repo/generated-source.sh --java")
        self.assertEqual(result.returncode, 0, result.stderr)
        args = log.read_text().splitlines()
        self.assertIn("-DTP_ONLY=zlib;protobuf;thrift_compiler", args)
        self.assertEqual(Path(args[args.index("--build") + 1]).resolve(),
                         (self.work / "repo/thirdparty/build").resolve())
        self.assertIn("thirdparty_codegen", args)
        self.assertFalse(any(str(shared) in arg for arg in args))

    def test_gensrc_uses_only_local_compilers(self):
        self.env["DORIS_THIRDPARTY"] = str(self.work / "shared")
        for kind, tool, output in (("proto", "protoc", "sample.pb.cc"),
                                   ("thrift", "thrift", "sample_types.cpp")):
            self.write(f"gensrc/{kind}/Makefile", (ROOT / f"gensrc/{kind}/Makefile").read_text())
            self.write(f"gensrc/{kind}/sample.{kind}")
            self.executable(f"thirdparty/installed/bin/{tool}", 'touch "$EXPECTED"')
            self.executable(f"shared/installed/bin/{tool}", "exit 91")
            dest = self.work / "gensrc/build/gen_cpp" / output
            self.env["EXPECTED"] = str(dest)
            result = self.run_bash(f"make -C gensrc/{kind} {tool.upper()}=/does/not/exist all")
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertTrue(dest.is_file())

    def test_native_gensrc_tracks_imports_in_one_build_tree(self):
        # Exercise the real CMake rules without building the two compilers.
        for name in ("CMakeLists.txt", "script/inspect_gensrc_deps.py"):
            self.write(f"gensrc/{name}", (ROOT / "gensrc" / name).read_text())
        self.write("gensrc/script/gen_build_version.sh",
                   'touch "$DORIS_GEN_CPP_DIR/version.h" "$DORIS_GEN_CPP_DIR/cloud_version.h"')
        self.write("gensrc/thrift/sample.thrift", "service Echo {}")
        base = self.write("gensrc/proto/base.proto", "first")
        self.write("gensrc/proto/child.proto", 'import "base.proto";')
        self.executable("thrift_compiler", '''
while [[ "$1" != -out ]]; do shift; done
touch "$2"/{sample_types,Echo}.{cpp,h}
''')
        self.executable("protoc", '''
for arg in "$@"; do
    case "$arg" in
        --cpp_out=*) out=${arg#*=} ;;
        --dependency_out=*) dep=${arg#*=} ;;
        *.proto) input=$arg ;;
    esac
done
stem=$(basename "$input" .proto)
base=$(dirname "$input")/base.proto
cat "$base" > "$out/$stem.pb.cc"
touch "$out/$stem.pb.h"
echo "$out/$stem.pb.cc $out/$stem.pb.h: $base" > "$dep"
''')
        self.write("CMakeLists.txt", f'''
cmake_minimum_required(VERSION 3.25)
project(gensrc_fixture NONE)
set(DORIS_REPO_DIR "${{CMAKE_SOURCE_DIR}}")
set(GENSRC_DIR "${{CMAKE_BINARY_DIR}}/gensrc")
include("{ROOT}/thirdparty/cmake/protobuf_generate.cmake")
foreach(tool IN ITEMS protoc thrift_compiler)
    add_executable(${{tool}} IMPORTED)
    set_target_properties(${{tool}} PROPERTIES IMPORTED_LOCATION "${{CMAKE_SOURCE_DIR}}/${{tool}}")
endforeach()
add_subdirectory(gensrc)
file(WRITE "${{CMAKE_BINARY_DIR}}/sources" "${{DORIS_GENSRC_SRCS}}")
''')
        build = "cmake --build out --target doris_gensrc"
        result = self.run_bash(f"cmake -S . -B out\n{build}")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        output = self.work / "out/gensrc/gen_cpp"
        self.assertIn("Echo.cpp", (self.work / "out/sources").read_text())
        self.assertTrue((output / "Echo.cpp").is_file())
        self.assertEqual((output / "child.pb.cc").read_text(), "first")
        base.write_text("second")
        result = self.run_bash(build)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual((output / "child.pb.cc").read_text(), "second")

    def test_env_sh_normalizes_legacy_installed_only_thirdparty(self):
        env_script = (ROOT / "env.sh").read_text()
        norm_block = env_script[env_script.index("# set DORIS_THIRDPARTY"):
                                env_script.index("# set DISABLE_BUILD_AZURE")]
        fake_home = self.work / "repo"
        (fake_home / "thirdparty").mkdir(parents=True, exist_ok=True)

        # Case 1: Legacy Docker ENV (/var/local/thirdparty) with only installed/ falls back to DORIS_HOME/thirdparty.
        legacy_tp = self.work / "legacy_tp"
        (legacy_tp / "installed/lib64").mkdir(parents=True, exist_ok=True)
        self.env.update(DORIS_HOME=str(fake_home), DORIS_THIRDPARTY=str(legacy_tp))
        res_legacy = self.run_bash(norm_block + '\nprintf "%s" "$DORIS_THIRDPARTY"')
        self.assertEqual(res_legacy.returncode, 0, res_legacy.stderr)
        self.assertEqual(res_legacy.stdout, str(fake_home / "thirdparty"))

        # Case 2: Shared source cache directory containing src/ is preserved.
        shared_tp = self.work / "shared_tp"
        (shared_tp / "src").mkdir(parents=True, exist_ok=True)
        self.env.update(DORIS_HOME=str(fake_home), DORIS_THIRDPARTY=str(shared_tp))
        res_shared = self.run_bash(norm_block + '\nprintf "%s" "$DORIS_THIRDPARTY"')
        self.assertEqual(res_shared.returncode, 0, res_shared.stderr)
        self.assertEqual(res_shared.stdout, str(shared_tp))

    def test_in_graph_cmake_wires_paimon_lance_and_avro(self):
        tp_cmake = (ROOT / "thirdparty/CMakeLists.txt").read_text()
        be_tp_cmake = (ROOT / "be/cmake/thirdparty.cmake").read_text()
        for module in ("avro", "lance_c", "paimon_rust"):
            self.assertTrue((ROOT / f"thirdparty/{module}-cmake/CMakeLists.txt").is_file(), module)
            self.assertIn(module, tp_cmake)
        for target in ("avrocpp_s", "lance_c", "paimon_c"):
            self.assertIn(target, be_tp_cmake)

    def archive_installer(self):
        script = (ROOT / "thirdparty/build-thirdparty.sh").read_text()
        return "\n".join(re.search(r"^" + name + r"\(\) \{\n.*?^\}", script, re.M | re.S)[0]
                         for name in ("install_rust_archive", "install_paimon_rust"))

    def test_header_archive_pair_publication(self):
        archive = self.write("build/libpaimon_c.a", "new archive")
        header = self.write("build/paimon.h", "new header")
        target_archive = self.work / "installed/lib64/libpaimon_c.a"
        target_header = self.work / "installed/include/paimon_rust/paimon.h"
        marker = target_archive.parent / ".paimon-installing"
        self.env.update(TP_INSTALL_DIR=str(self.work / "installed"), STRIP_TP_LIB="OFF",
                        KERNEL="Linux", ARCHIVE=str(archive), HEADER=str(header))
        failures = {
            "header-copy": 'cp() { if [[ "$1" = -p && "$2" = "$HEADER" ]]; then '
                           'printf partial > "${@: -1}"; return 1; fi; command cp "$@"; }',
            "archive-publish": 'mv() { if [[ "${@: -1}" = */libpaimon_c.a ]]; then return 1; fi; '
                               'command mv "$@"; }',
            "header-publish": 'mv() { if [[ "${@: -1}" = */paimon.h ]]; then return 1; fi; '
                              'command mv "$@"; }',
            "success": "",
        }
        for replacement in (False, True):
            for stage, injection in failures.items():
                with self.subTest(replacement=replacement, stage=stage):
                    for path in (target_archive, target_header, marker):
                        if path.exists():
                            path.unlink()
                        path.parent.mkdir(parents=True, exist_ok=True)
                    if replacement:
                        target_archive.write_text("old archive")
                        target_header.write_text("old header")
                    result = self.run_bash(self.archive_installer() + "\n" + injection
                                           + '\ninstall_paimon_rust "$ARCHIVE" "$HEADER"')
                    if stage == "success":
                        self.assertEqual(result.returncode, 0, result.stderr)
                        self.assertEqual(target_header.read_text(), "new header")
                        self.assertEqual(target_archive.read_text(), "new archive")
                        self.assertFalse(marker.exists())
                    else:
                        self.assertNotEqual(result.returncode, 0)
                        if replacement:
                            self.assertEqual(target_header.read_text(), "old header")
                        else:
                            self.assertFalse(target_header.exists())
                        self.assertEqual(marker.exists(), stage != "header-copy")
                        # A retry must repair the pair and clear its incomplete marker.
                        retry = self.run_bash(self.archive_installer()
                                              + '\ninstall_paimon_rust "$ARCHIVE" "$HEADER"')
                        self.assertEqual(retry.returncode, 0, retry.stderr)
                        self.assertEqual(target_header.read_text(), "new header")
                        self.assertEqual(target_archive.read_text(), "new archive")
                        self.assertFalse(marker.exists())
                    self.assertEqual(list(target_header.parent.glob("*.tmp.*")), [])

    def check_archive_publication(self, name):
        source = self.write("build/" + name, "new archive")
        source.chmod(0o644)
        destination = self.work / "installed/lib64" / name
        destination.parent.mkdir(parents=True, exist_ok=True)
        self.env.update(TP_INSTALL_DIR=str(self.work / "installed"),
                        STRIP_TP_LIB="ON", KERNEL="Linux", ARCHIVE=str(source))
        failures = {
            "copy": 'cp() { printf partial > "${@: -1}"; return 1; }',
            "strip": 'strip() { printf damaged > "${@: -1}"; return 1; }',
            "publish": 'mv() { return 1; }',
            "success": '',
        }
        for replacement in (False, True):
            for stage, injection in failures.items():
                with self.subTest(archive=name, replacement=replacement, stage=stage):
                    if destination.exists():
                        destination.unlink()
                    if replacement:
                        destination.write_text("old archive")
                    # Execute the production publisher with failures after partial copy/strip;
                    # neither a first install nor a replacement may expose those bytes.
                    result = self.run_bash(self.archive_installer() +
                                           '\nstrip() { :; }\n' + injection +
                                           '\ninstall_rust_archive "$ARCHIVE"')
                    if stage == "success":
                        self.assertEqual(result.returncode, 0, result.stderr)
                        self.assertEqual(destination.read_text(), "new archive")
                        self.assertEqual(destination.stat().st_mode & 0o777, 0o644)
                    else:
                        self.assertNotEqual(result.returncode, 0)
                        if replacement:
                            self.assertEqual(destination.read_text(), "old archive")
                        else:
                            self.assertFalse(destination.exists())
                    self.assertEqual(list(destination.parent.glob(name + ".tmp.*")), [])

    def test_atomic_lance_archive_publication(self):
        self.check_archive_publication("liblance_c.a")

    def test_atomic_paimon_archive_publication(self):
        self.check_archive_publication("libpaimon_c.a")

    def check_header(self, offline, inherited_offline="", cargo_override=True):
        script = (ROOT / "thirdparty/build-thirdparty.sh").read_text()
        function = re.search(r"^build_paimon_rust\(\) \{\n.*?^\}", script, re.M | re.S)[0]
        cargo = self.executable("custom/cargo", r'''case "$1" in
    --version) echo 'cargo 1.95.0' ;;
    build)
        test "$OPENSSL_DIR" = "$TP_INSTALL_DIR"
        mkdir -p "$CARGO_TARGET_DIR/release"
        printf 'archive' > "$CARGO_TARGET_DIR/release/libpaimon_c.a"
        ;;
    metadata) printf '%s' "${CARGO_NET_OFFLINE:-unset}" > "$METADATA_LOG" ;;
    *) exit 90 ;;
esac
''')
        # PATH's Cargo deliberately fails: metadata must use the selected executable.
        self.executable("bin/cargo", "exit 91\n")
        self.executable("src/.doris-cbindgen-0.29.4/bin/cbindgen", r'''"${CARGO:-cargo}" metadata
while [[ "$1" != --output ]]; do shift; done
printf '/* Generated test header */\n' > "$2"
''')
        self.write("src/paimon/Cargo.toml")
        self.env.update(PATH=str(self.work / "bin") + os.pathsep + os.environ["PATH"],
                        TP_SOURCE_DIR=str(self.work / "src"), PAIMON_RUST_SOURCE="paimon",
                        TP_INSTALL_DIR=str(self.work / "installed"), BUILD_DIR="build",
                        PARALLEL="1", KERNEL="Linux", STRIP_TP_LIB="OFF",
                        RUSTUP_TOOLCHAIN="1.95.0", PAIMON_RUST_CARGO_OFFLINE=offline,
                        METADATA_LOG=str(self.work / "metadata.log"))
        if cargo_override:
            self.env["PAIMON_RUST_CARGO"] = str(cargo)
        else:
            self.env.pop("PAIMON_RUST_CARGO", None)
            self.env["CARGO"] = str(cargo)
        if inherited_offline:
            self.env["CARGO_NET_OFFLINE"] = inherited_offline
        result = self.run_bash("check_if_source_exist() { :; }\n" + self.archive_installer()
                               + "\n" + function + "\nbuild_paimon_rust")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        expected = "true" if offline.upper() == "ON" else inherited_offline or "unset"
        self.assertEqual((self.work / "metadata.log").read_text(), expected)
        self.assertTrue((self.work / "installed/include/paimon_rust/paimon.h").exists())
        self.assertTrue((self.work / "installed/lib64/libpaimon_c.a").exists())

    def test_header_uses_selected_cargo(self):
        self.check_header("OFF")

    def test_header_metadata_is_offline(self):
        self.check_header("on", cargo_override=False)

    def test_offline_override_wins(self):
        self.check_header("ON", inherited_offline="false", cargo_override=False)

    def test_inherited_offline_is_preserved(self):
        self.check_header("OFF", inherited_offline="true", cargo_override=False)

    def test_header_respects_cbindgen_override(self):
        override = self.executable("override/cbindgen", r'''"${CARGO:-cargo}" metadata
while [[ "$1" != --output ]]; do shift; done
printf '/* Generated via PAIMON_RUST_CBINDGEN */\n' > "$2"
''')
        self.env["PAIMON_RUST_CBINDGEN"] = str(override)
        self.check_header("ON")
        self.assertIn("PAIMON_RUST_CBINDGEN",
                      (self.work / "installed/include/paimon_rust/paimon.h").read_text())

    def test_download_ensure_reunpacks_archive_only_tree_with_no_same_owner(self):
        tp_dir = self.work / "tp"
        src_dir = tp_dir / "src"
        src_dir.mkdir(parents=True, exist_ok=True)
        (tp_dir / "patches/source-build").mkdir(parents=True, exist_ok=True)

        # Create >10 cached tarballs with unpacked directories removed (matching
        # build-thirdparty.sh cleanup_pkg_source before build.sh runs --ensure).
        vars_lines = [
            f'export TP_SOURCE_DIR="{src_dir}"',
            f'export TP_INSTALL_DIR="{tp_dir / "installed"}"',
            f'export TP_PATCH_DIR="{tp_dir / "patches"}"',
        ]
        pkg_names = ["ZLIB"] + [f"PKG{i}" for i in range(12)]
        for pkg in pkg_names:
            src_name = "zlib-1.3.1" if pkg == "ZLIB" else f"{pkg.lower()}-1.0"
            tar_name = f"{src_name}.tar.gz"
            stage = self.work / "stage" / src_name
            stage.mkdir(parents=True, exist_ok=True)
            (stage / "header.h").write_text(f"/* {pkg} */\n")
            tar_path = src_dir / tar_name
            with tarfile.open(str(tar_path), "w:gz") as tf:
                tf.add(str(stage), arcname=src_name)
            digest = hashlib.md5(tar_path.read_bytes()).hexdigest()
            vars_lines.extend([
                f'{pkg}_DOWNLOAD="https://example.invalid/{tar_name}"',
                f'{pkg}_NAME="{tar_name}"',
                f'{pkg}_SOURCE="{src_name}"',
                f'{pkg}_MD5SUM="{digest}"',
            ])
        quoted_pkgs = " ".join(f"'{p}'" for p in pkg_names)
        vars_lines.append(f"export TP_ARCHIVES=({quoted_pkgs})")
        (tp_dir / "vars.sh").write_text("\n".join(vars_lines) + "\n")

        tar_log = self.work / "tar.log"
        real_tar = subprocess.check_output(["bash", "-c", "command -v tar"],
                                           universal_newlines=True).strip()
        self.executable("bin/tar", f'printf "%s\\n" "$*" >> "{tar_log}"\nexec "{real_tar}" "$@"\n')
        self.executable("bin/wget", 'echo "unexpected network download" >&2\nexit 1\n')

        self.env.update(
            PATH=str(self.work / "bin") + os.pathsep + os.environ["PATH"],
            TP_DIR=str(tp_dir),
            DORIS_HOME=str(self.work / "fake_home"),
        )
        res = self.run_bash(f'bash "{ROOT / "thirdparty/download-thirdparty.sh"}" --ensure')
        self.assertEqual(res.returncode, 0, res.stdout + res.stderr)
        self.assertTrue((src_dir / "zlib-1.3.1/header.h").is_file())
        for i in range(12):
            self.assertTrue((src_dir / f"pkg{i}-1.0/header.h").is_file())
        logged_calls = tar_log.read_text().splitlines()
        self.assertEqual(len(logged_calls), len(pkg_names))
        for call in logged_calls:
            self.assertIn("--no-same-owner", call)


if __name__ == "__main__":
    unittest.main(verbosity=2)
