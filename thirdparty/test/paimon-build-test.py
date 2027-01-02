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

import os
from pathlib import Path
import re
import shutil
import subprocess
import tempfile
import unittest


ROOT = Path(__file__).resolve().parents[2]
MEMORY_POOL_ABI_HEADER = "void paimon_resource_context_create_with_pool(void);\n"


class PaimonBuildTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        fixtures = tempfile.TemporaryDirectory()
        cls.addClassCleanup(fixtures.cleanup)
        path = Path(fixtures.name)
        cls.archives = {}
        for version, source in (("current", MEMORY_POOL_ABI_HEADER.replace(";", " {}")),
                                ("old", "void paimon_resource_context_create(void) {}\n")):
            source_path = path / (version + ".c")
            object_path = path / (version + ".o")
            archive_path = path / (version + ".a")
            source_path.write_text(source)
            subprocess.run(["cc", "-c", source_path, "-o", object_path], check=True)
            subprocess.run(["ar", "rcs", archive_path, object_path], check=True)
            cls.archives[version] = archive_path

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.work = Path(self.temp.name)
        self.env = dict(os.environ)
        for key in ("CARGO", "CARGO_NET_OFFLINE", "RUSTUP_TOOLCHAIN"):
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
        return subprocess.run(["bash", "-eo", "pipefail", "-c", script], env=self.env,
                              cwd=self.work, text=True, capture_output=True)

    def check_install(self, system, missing, clean=0, empty=None, expect_rebuild=False, installed_only=False,
                      build_be=1, compile_bench=0, expect_reuse=False, stale=(),
                      expect_paimon_rebuild=False, publish_abi=True):
        # Subtests share the fixture directory; a prior rebuild must not mask a later skipped gate.
        (self.work / "build.log").unlink(missing_ok=True)
        if missing is not None:
            (self.work / "installed" / missing).unlink(missing_ok=True)
        script = (ROOT / "build.sh").read_text()
        gate = script[script.index("# build thirdparty libraries if necessary."):
                      script.index("update_submodule() {")]
        sentinel = re.search(r"else\n    LAST_THIRDPARTY_LIB='([^']+)'", gate)[1]
        if system == "Darwin":
            sentinel = "libbrotlienc.a"
        files = ["lib/" + sentinel, "lib64/liblance_c.a", "lib64/libpaimon_c.a",
                 "lib/libavrocpp_s.a", "include/avro/Generic.hh",
                 "include/paimon_rust/paimon.h"]
        paimon_header = "include/paimon_rust/paimon.h"
        paimon_archive = "lib64/libpaimon_c.a"
        for name in files:
            if name != missing:
                if name == paimon_archive and name != empty:
                    destination = self.write("installed/" + name)
                    shutil.copyfile(self.archives["old" if name in stale else "current"], destination)
                else:
                    text = MEMORY_POOL_ABI_HEADER if name == paimon_header and name not in stale else "complete"
                    self.write("installed/" + name, "" if name == empty else text)
        # Execute the real installation gate, replacing only the expensive build.
        if not installed_only:
            current_header = self.write("current.h", MEMORY_POOL_ABI_HEADER)
            self.executable("build-thirdparty.sh", r'''printf '%s\n' "$*" > "$BUILD_LOG"
if [[ "$PUBLISH_ABI" == 1 ]]; then
    mkdir -p installed/include/paimon_rust installed/lib64
    cp "$CURRENT_HEADER" installed/include/paimon_rust/paimon.h
    cp "$CURRENT_ARCHIVE" installed/lib64/libpaimon_c.a
fi
''')
            self.env.update(CURRENT_HEADER=str(current_header), CURRENT_ARCHIVE=str(self.archives["current"]),
                            PUBLISH_ABI=str(int(publish_abi)))
        self.env.update(DORIS_THIRDPARTY=str(self.work), TARGET_SYSTEM=system,
                        CLEAN=str(clean), PARALLEL="2", BUILD_LOG=str(self.work / "build.log"),
                        BUILD_BE=str(build_be), COMPILE_BENCH=str(compile_bench))
        result = self.run_bash(gate)
        rebuild = (missing is not None or expect_rebuild) and not expect_reuse
        if installed_only and (rebuild or expect_paimon_rebuild):
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("Refresh the compilation image", result.stderr)
            self.assertEqual((self.work / "installed/lib64/liblance_c.a").read_text(), "complete")
            return
        if publish_abi:
            self.assertEqual(result.returncode, 0, result.stderr)
        else:
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("rebuild did not produce the memory-pool callback ABI", result.stderr)
        self.assertEqual((self.work / "build.log").exists(), rebuild or expect_paimon_rebuild)
        if rebuild:
            args = (self.work / "build.log").read_text().strip()
            self.assertEqual(args, "-j 2" + (" --clean" if clean else ""))
            # A full rebuild also replaces Lance built with the previous Rust version.
            self.assertFalse((self.work / "installed/lib64/liblance_c.a").exists())
        else:
            self.assertEqual((self.work / "installed/lib64/liblance_c.a").read_text(), "complete")
            if expect_paimon_rebuild:
                self.assertEqual((self.work / "build.log").read_text().strip(), "-j 2 paimon_rust")

    def test_old_linux_install_rebuilds(self):
        self.check_install("Linux", "lib64/libpaimon_c.a")

    def test_old_macos_install_rebuilds(self):
        self.check_install("Darwin", "lib64/libpaimon_c.a")

    def test_missing_header_rebuilds(self):
        self.check_install("Linux", "include/paimon_rust/paimon.h")

    def test_missing_lance_rebuilds(self):
        self.check_install("Linux", "lib64/liblance_c.a")

    def test_clean_option_is_preserved(self):
        self.check_install("Linux", "lib64/libpaimon_c.a", clean=1)

    def test_complete_install_is_reused(self):
        self.check_install("Linux", None)

    def test_stale_paimon_abi_rebuilds_only_paimon(self):
        for stale in (("include/paimon_rust/paimon.h", "lib64/libpaimon_c.a"),
                      ("include/paimon_rust/paimon.h",), ("lib64/libpaimon_c.a",)):
            with self.subTest(stale=stale):
                self.check_install("Linux", None, stale=stale, expect_paimon_rebuild=True)

    def test_installed_only_stale_paimon_abi_preserves_dependencies(self):
        self.check_install("Linux", None, stale=("lib64/libpaimon_c.a",),
                           installed_only=True, expect_paimon_rebuild=True)

    def test_stale_abi_after_rebuild_is_rejected(self):
        self.check_install("Linux", None, stale=("lib64/libpaimon_c.a",),
                           expect_paimon_rebuild=True, publish_abi=False)

    def test_fe_only_reuses_install_with_stale_paimon_abi(self):
        self.check_install("Linux", None, stale=("lib64/libpaimon_c.a",),
                           build_be=0, installed_only=True)

    def test_compile_bench_requires_paimon_memory_pool_abi(self):
        self.check_install("Linux", None, stale=("lib64/libpaimon_c.a",),
                           build_be=0, compile_bench=1, expect_paimon_rebuild=True)

    def test_missing_avro_artifacts_rebuilds(self):
        for system in ("Linux", "Darwin"):
            for artifact in ("lib/libavrocpp_s.a", "include/avro/Generic.hh"):
                with self.subTest(system=system, artifact=artifact):
                    self.check_install(system, artifact)

    def test_empty_avro_artifacts_rebuilds(self):
        for artifact in ("lib/libavrocpp_s.a", "include/avro/Generic.hh"):
            with self.subTest(artifact=artifact):
                self.check_install("Linux", None, empty=artifact, expect_rebuild=True)

    def test_installed_only_missing_avro_preserves_dependencies(self):
        self.check_install("Linux", "lib/libavrocpp_s.a", installed_only=True)

    def test_fe_only_reuses_install_without_native_avro(self):
        for installed_only in (False, True):
            for artifact in ("lib/libavrocpp_s.a", "include/avro/Generic.hh"):
                with self.subTest(installed_only=installed_only, artifact=artifact):
                    self.check_install("Linux", artifact, installed_only=installed_only,
                                       build_be=0, expect_reuse=True)

    def test_fe_only_reuses_install_with_empty_native_avro(self):
        self.check_install("Linux", None, empty="lib/libavrocpp_s.a", expect_reuse=True,
                           build_be=0, installed_only=True)

    def test_compile_bench_requires_native_avro(self):
        self.check_install("Linux", "lib/libavrocpp_s.a", build_be=0, compile_bench=1)

    def test_installed_only_image_preserves_dependencies(self):
        self.check_install("Linux", "lib64/libpaimon_c.a", installed_only=True)

    def test_installed_only_complete_image_is_reused(self):
        self.check_install("Linux", None, installed_only=True)

    def test_installed_only_interrupted_pair_preserves_dependencies(self):
        self.write("installed/lib64/.paimon-installing")
        self.check_install("Linux", None, expect_rebuild=True, installed_only=True)

    def test_incomplete_pair_rebuilds(self):
        self.write("installed/lib64/.paimon-installing")
        self.check_install("Linux", None, expect_rebuild=True)

    def test_empty_header_rebuilds(self):
        self.check_install("Linux", None, empty="include/paimon_rust/paimon.h", expect_rebuild=True)

    def test_empty_archive_rebuilds(self):
        self.check_install("Linux", None, empty="lib64/libpaimon_c.a", expect_rebuild=True)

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

    def check_header(self, offline, inherited_offline="", cargo_override=True, repeat=False):
        script = (ROOT / "thirdparty/build-thirdparty.sh").read_text()
        function = re.search(r"^build_paimon_rust\(\) \{\n.*?^\}", script, re.M | re.S)[0]
        cargo = self.executable("custom/cargo", r'''case "$1" in
    --version) echo 'cargo 1.95.0' ;;
    build)
        test "$OPENSSL_DIR" = "$TP_INSTALL_DIR"
        grep -q '^pub unsafe extern "C" fn paimon_resource_context_create_with_pool(' bindings/c/src/resource.rs
        mkdir -p "$CARGO_TARGET_DIR/release"
        printf 'archive' > "$CARGO_TARGET_DIR/release/libpaimon_c.a"
        ;;
    metadata) printf '%s' "${CARGO_NET_OFFLINE:-unset}" > "$METADATA_LOG" ;;
    *) exit 90 ;;
esac
''')
        # PATH's Cargo deliberately fails: metadata must use the selected executable.
        self.executable("bin/cargo", "exit 91\n")
        cbindgen = self.executable("bin/cbindgen", r'''"${CARGO:-cargo}" metadata
while [[ "$1" != --output ]]; do shift; done
printf '/* Generated test header */\n' > "$2"
''')
        self.write("src/paimon/Cargo.toml")
        self.write("src/paimon/bindings/c/src/resource.rs", "\n" * 15 + """// under the License.

use std::ffi::c_void;

use paimon::resource::ResourceContext;

use crate::error::{check_non_null, paimon_error};
use crate::result::paimon_result_resource_context;
use crate::types::{paimon_resource_context, paimon_resource_metrics};

/// Create a shared reader and writer reservation budget in bytes.
/// Zero rejects nonempty reservations.
#[no_mangle]
""" + "\n" * 58 + "        }\n    }\n}\n")
        self.env.update(PATH=str(self.work / "bin") + os.pathsep + os.environ["PATH"],
                        TP_DIR=str(ROOT / "thirdparty"),
                        TP_SOURCE_DIR=str(self.work / "src"), PAIMON_RUST_SOURCE="paimon",
                        TP_INSTALL_DIR=str(self.work / "installed"), BUILD_DIR="build",
                        PARALLEL="1", KERNEL="Linux", STRIP_TP_LIB="OFF",
                        RUSTUP_TOOLCHAIN="1.95.0", PAIMON_RUST_CARGO_OFFLINE=offline,
                        PAIMON_RUST_CBINDGEN=str(cbindgen),
                        METADATA_LOG=str(self.work / "metadata.log"))
        if cargo_override:
            self.env["PAIMON_RUST_CARGO"] = str(cargo)
        else:
            self.env.pop("PAIMON_RUST_CARGO", None)
            self.env["CARGO"] = str(cargo)
        if inherited_offline:
            self.env["CARGO_NET_OFFLINE"] = inherited_offline
        build = ("check_if_source_exist() { :; }\n" + self.archive_installer()
                 + "\n" + function + "\nbuild_paimon_rust")
        for _ in range(2 if repeat else 1):
            result = self.run_bash(build)
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        expected = "true" if offline.upper() == "ON" else inherited_offline or "unset"
        self.assertEqual((self.work / "metadata.log").read_text(), expected)
        self.assertTrue((self.work / "installed/include/paimon_rust/paimon.h").exists())
        self.assertTrue((self.work / "installed/lib64/libpaimon_c.a").exists())

    def test_header_uses_selected_cargo(self):
        self.check_header("OFF")

    def test_rebuilding_patched_paimon_source_succeeds(self):
        self.check_header("OFF", repeat=True)

    def test_header_metadata_is_offline(self):
        self.check_header("on", cargo_override=False)

    def test_offline_override_wins(self):
        self.check_header("ON", inherited_offline="false", cargo_override=False)

    def test_inherited_offline_is_preserved(self):
        self.check_header("OFF", inherited_offline="true", cargo_override=False)


if __name__ == "__main__":
    unittest.main(verbosity=2)
